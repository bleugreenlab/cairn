use std::sync::LazyLock;
use std::time::Duration;

use cairn_common::protocol::CallbackRequest;
use cairn_db::turso::params;
use serde_json::Value;
use tokio::sync::broadcast;

use crate::callback::types::{ChangeItem, ChangeMode};
use crate::orchestrator::Orchestrator;
use crate::runs::durable_suspend::{self, Condition, Record};
use crate::runs::tool_use_correlation::{claim_tool_use_id, Claim};
use cairn_core_base::storage::{LocalDb, RowExt};

pub const RESUME_GATE_SUSPENDED_MARKER: &str =
    "Resume gate suspended; the same write call will resume with its gate owner's answer.";

const RECHECK_EVERY: Duration = Duration::from_secs(60);

const GATE_ACTS: [&str; 3] = ["confirmed", "defer", "action"];

static CHANGES: LazyLock<broadcast::Sender<String>> = LazyLock::new(|| broadcast::channel(256).0);

pub(crate) fn gate_changed(job_id: &str) {
    let _ = CHANGES.send(job_id.to_string());
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeGateWrite {
    pub job_id: String,
    pub output_name: String,
    pub version: i64,
    pub artifact_uri: String,
}

pub async fn writes_resume_gate(orch: &Orchestrator, item: &ChangeItem) -> bool {
    if !matches!(
        item.mode,
        ChangeMode::Create | ChangeMode::Patch | ChangeMode::Replace
    ) {
        return false;
    }
    if item
        .payload
        .as_ref()
        .and_then(Value::as_object)
        .is_some_and(|fields| GATE_ACTS.iter().any(|act| fields.contains_key(*act)))
    {
        return false;
    }
    let Some(resource) = cairn_uri::parse_uri(&item.target) else {
        return false;
    };
    let (project, number, exec_seq, node_id, task_name, name) = match resource {
        cairn_uri::CairnResource::NodeArtifact {
            project,
            number,
            exec_seq,
            node_id,
            name,
        } => (project, number, exec_seq, node_id, None, name),
        cairn_uri::CairnResource::TaskArtifact {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            name,
        } => (project, number, exec_seq, node_id, Some(task_name), name),
        _ => return false,
    };
    let Some(name) = name else {
        return false;
    };
    let db = orch.db.for_project(&project).await;
    let Ok(job_id) = crate::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
        &db,
        &project,
        number,
        exec_seq,
        &node_id,
        task_name.as_deref(),
    )
    .await
    else {
        return false;
    };
    crate::artifacts::contract::resolve_artifact_contract(
        orch,
        &job_id,
        task_name.as_deref(),
        Some(&name),
    )
    .await
    .is_resume_gate()
}

pub struct Admitted {
    record: Record,
    handoff: durable_suspend::ParkHandoff,
    db: std::sync::Arc<LocalDb>,
}

impl Admitted {
    pub fn version(&self) -> i64 {
        match &self.record.condition {
            Condition::ArtifactGate { version, .. } => *version,
            _ => 0,
        }
    }

    pub fn start(self, orch: &Orchestrator) {
        let orch = orch.clone();
        let Admitted {
            record,
            handoff,
            db,
        } = self;
        cairn_common::task::spawn(async move {
            if !handoff.parked().await {
                log::warn!(
                    "resume gate wait {} was never parked; leaving it for startup reconciliation",
                    record.id
                );
                return;
            }
            review_if_gate_left_alone(&orch, &db, &record.job_id).await;
            if catch_up_feedback(&orch, &db, &record).await {
                return;
            }
            resolve_parked(orch, db, record).await;
        });
    }

    pub fn fail(self, orch: &Orchestrator, error: String) {
        let orch = orch.clone();
        let Admitted {
            record,
            handoff,
            db,
        } = self;
        cairn_common::task::spawn(async move {
            if !handoff.parked().await {
                return;
            }
            let text = format!("The resume gate's version was not stored: {error}");
            durable_suspend::drive_resolution(
                &orch,
                &db,
                &record,
                durable_suspend::Answer::new(&text, true),
                false,
            )
            .await;
        });
    }
}

pub async fn admit(
    orch: &Orchestrator,
    request: &CallbackRequest,
    job_id: &str,
    output_name: &str,
    artifact_uri: &str,
) -> Result<Admitted, String> {
    let refuse = |why: &str| {
        format!("`{output_name}` is a resume gate, and this write could not wait for its gate owner: {why}. Nothing was stored.")
    };
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| refuse("a resume gate is written by its producer's own run"))?;
    if ctx.job_id != job_id {
        return Err(refuse("a resume gate is written by its producer's own run"));
    }
    let parked = {
        let job_id = job_id.to_string();
        db.read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(
                async move { cairn_db::artifacts::pending_resume_gate_conn(conn, &job_id).await },
            )
        })
        .await
        .map_err(|error| refuse(&error.to_string()))?
    };
    if let Some((chain, version)) = parked {
        return Err(refuse(&format!(
            "`{chain}` v{version} is still waiting on its gate owner, and one write waits at a time"
        )));
    }
    let turn_id = orch
        .process_state
        .get_current_turn_id(&ctx.run_id)
        .ok_or_else(|| refuse("the write has no active turn to park"))?;
    let session_id = durable_suspend::run_session(&db, &ctx.run_id)
        .await
        .map_err(|error| refuse(&error))?
        .ok_or_else(|| refuse("the write has no active session"))?;
    let tool_use_id = match request.tool_use_id.clone() {
        Some(id) => id,
        None => {
            let name = output_name.to_string();
            match claim_tool_use_id(&db, &ctx.run_id, &turn_id, move |tool, input| {
                writes_named_artifact(tool, input, &name)
            })
            .await
            {
                Claim::One(id) => id,
                Claim::None => return Err(refuse("its write call could not be found in this turn")),
                Claim::Ambiguous(_) => {
                    return Err(refuse(
                        "several identical write calls of this turn write this artifact, and answering one would risk answering another",
                    ))
                }
            }
        }
    };
    let next_version = {
        let (job_id, name) = (job_id.to_string(), output_name.to_string());
        db.read(move |conn| {
            let (job_id, name) = (job_id.clone(), name.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COALESCE(MAX(version), 0) + 1 FROM artifacts
                          WHERE job_id = ?1 AND output_name = ?2",
                        params![job_id.as_str(), name.as_str()],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => row.i64(0)?,
                    None => 1,
                })
            })
        })
        .await
        .map_err(|error| refuse(&error.to_string()))?
    };
    let record = Record {
        id: cairn_common::ids::mint_child(&ctx.run_id),
        job_id: ctx.job_id,
        run_id: ctx.run_id,
        session_id,
        turn_id,
        tool_use_id,
        condition: Condition::ArtifactGate {
            artifact_job_id: job_id.to_string(),
            output_name: output_name.to_string(),
            version: next_version,
            artifact_uri: artifact_uri.to_string(),
        },
        deadline: None,
        created: chrono::Utc::now().timestamp_millis(),
    };
    let handoff = durable_suspend::suspend(orch, &db, &record)
        .await
        .map_err(|error| refuse(&error))?;
    Ok(Admitted {
        record,
        handoff,
        db,
    })
}

fn writes_named_artifact(tool: &str, input: &Value, name: &str) -> bool {
    (tool == "write" || tool.ends_with("__write"))
        && input
            .get("changes")
            .and_then(Value::as_array)
            .is_some_and(|changes| {
                changes.iter().any(|item| {
                    matches!(
                        item.get("mode").and_then(Value::as_str),
                        Some("create" | "patch" | "replace")
                    ) && item
                        .get("target")
                        .and_then(Value::as_str)
                        .is_some_and(|target| {
                            target.split('?').next().is_some_and(|path| {
                                path.rsplit('/').next() == Some(name)
                                    || path == format!("cairn:~/{name}")
                            })
                        })
                })
            })
}

pub(crate) async fn review_if_gate_left_alone(orch: &Orchestrator, db: &LocalDb, job_id: &str) {
    let issue_id = match db
        .query_opt(
            "SELECT issue_id FROM jobs WHERE id = ?1",
            params![job_id],
            |row| row.opt_text(0),
        )
        .await
    {
        Ok(Some(Some(issue_id))) => issue_id,
        Ok(_) => return,
        Err(error) => {
            log::warn!("review on resume-gate park of job {job_id}: {error}");
            return;
        }
    };
    let (orch_for_review, job_id) = (orch.clone(), job_id.to_string());
    orch.spawn_detached(async move {
        crate::orchestrator::lifecycle::review_push::evaluate_resume_gate(
            &orch_for_review,
            &issue_id,
            &job_id,
        )
        .await;
    });
}

pub(crate) async fn resolve_parked(
    orch: Orchestrator,
    db: std::sync::Arc<LocalDb>,
    record: Record,
) {
    let Ok(result) = trigger(&db, &record).await else {
        return;
    };
    durable_suspend::drive_resolution(&orch, &db, &record, &result, false).await;
    if let Err(error) = crate::execution::advancement::recompute_job(&orch, &record.job_id) {
        log::warn!(
            "recompute after resolving resume gate {}: {error}",
            record.id
        );
    }
}

pub(crate) async fn trigger(db: &LocalDb, record: &Record) -> Result<String, String> {
    let Condition::ArtifactGate {
        artifact_job_id,
        output_name,
        version,
        artifact_uri,
    } = &record.condition
    else {
        return Err("this wait is not a resume gate".into());
    };
    // WHY: Subscribe before reading so a commit between the read and first receive still wakes us.
    let mut changes = CHANGES.subscribe();
    loop {
        if !durable_suspend::still_pending(db, &record.id).await {
            return Err("this resume gate was answered by another path".into());
        }
        match standing(db, artifact_job_id, output_name, *version).await {
            Ok(Some(answer)) => return Ok(answer.render(artifact_uri, *version)),
            Ok(None) => {}
            Err(error) => log::warn!("reading resume gate {}: {error}", record.id),
        }
        let wake = tokio::time::timeout(RECHECK_EVERY, async {
            loop {
                match changes.recv().await {
                    Ok(changed) if &changed == artifact_job_id => break,
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => break,
                    Err(broadcast::error::RecvError::Closed) => std::future::pending::<()>().await,
                }
            }
        });
        let _ = wake.await;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    Confirmed { at: i64 },
    Closed { reason: &'static str },
}

impl Answer {
    fn render(&self, uri: &str, version: i64) -> String {
        match self {
            Answer::Confirmed { at } => serde_json::json!({
                "outcome": "confirmed",
                "artifact": uri,
                "version": version,
                "at": crate::clock::stamp(*at).unwrap_or_else(|| at.to_string()),
                "note": format!("Your gate owner confirmed v{version} of {uri}. Your session continues; carry on with the work it unblocks."),
            }),
            Answer::Closed { reason } => serde_json::json!({
                "outcome": "closed",
                "artifact": uri,
                "version": version,
                "reason": reason,
                "note": format!("Nothing will confirm v{version} of {uri}: {reason}."),
            }),
        }
        .to_string()
    }
}

async fn standing(
    db: &LocalDb,
    job_id: &str,
    output_name: &str,
    version: i64,
) -> Result<Option<Answer>, String> {
    let (job_id, output_name) = (job_id.to_string(), output_name.to_string());
    db.read(move |conn| {
        let (job_id, output_name) = (job_id.clone(), output_name.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT confirmed, updated_at FROM artifacts
                      WHERE job_id = ?1 AND output_name = ?2 AND version = ?3",
                    params![job_id.as_str(), output_name.as_str(), version],
                )
                .await?;
            match rows.next().await? {
                Some(row) if row.i64(0)? != 0 => {
                    return Ok(Some(Answer::Confirmed { at: row.i64(1)? }));
                }
                Some(_) => {}
                None => {
                    return Ok(Some(Answer::Closed {
                        reason: "its version was never stored; write it again",
                    }))
                }
            }
            drop(rows);
            let mut rows = conn
                .query(
                    concat!(
                        "SELECT j.status IN ('complete', 'failed', 'cancelled'),
                                COALESCE(i.status IN (",
                        cairn_db::resolved_issue_statuses_sql!(),
                        "), 0),
                                COALESCE(e.lifecycle IN ('superseded', 'withdrawn'), 0)
                           FROM jobs j
                           LEFT JOIN issues i ON i.id = j.issue_id
                           LEFT JOIN executions e ON e.id = j.execution_id
                          WHERE j.id = ?1"
                    ),
                    params![job_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(Some(Answer::Closed {
                    reason: "its job no longer exists",
                }));
            };
            Ok(if row.i64(1)? != 0 {
                Some(Answer::Closed {
                    reason: "its issue was resolved",
                })
            } else if row.i64(2)? != 0 {
                Some(Answer::Closed {
                    reason: "its execution was superseded",
                })
            } else if row.i64(0)? != 0 {
                Some(Answer::Closed {
                    reason: "its job ended",
                })
            } else {
                None
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn check_confirm_target(
    orch: &Orchestrator,
    job_id: &str,
    name: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let (owned_job, owned_name) = (job_id.to_string(), name.to_string());
    let (parked, newest) = db
        .read(move |conn| {
            let (job_id, name) = (owned_job.clone(), owned_name.clone());
            Box::pin(async move {
                let parked = cairn_db::artifacts::pending_resume_gate_conn(conn, &job_id).await?;
                let mut rows = conn
                    .query(
                        "SELECT version, confirmed, resumes_producer FROM artifacts
                          WHERE job_id = ?1 AND output_name = ?2
                          ORDER BY version DESC LIMIT 1",
                        params![job_id.as_str(), name.as_str()],
                    )
                    .await?;
                let newest = match rows.next().await? {
                    Some(row) => Some((row.i64(0)?, row.i64(1)? != 0, row.i64(2)? != 0)),
                    None => None,
                };
                Ok((parked, newest))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match (parked, newest) {
        (Some((chain, version)), _) if chain != name => Err(format!(
            "`{name}` is not what this node waits on: its `{chain}` v{version} is parked on its gate owner's answer. Confirm `{chain}` instead, or answer it with a message. Nothing was confirmed."
        )),
        (None, Some((version, false, true))) => Err(format!(
            "Nothing is waiting on `{name}` v{version}: its producer's wait ended (answered with feedback, or its issue or job settled), so there is nothing to confirm. Its next version waits for confirmation again. Nothing was confirmed."
        )),
        (None, Some((version, true, true))) => Err(format!(
            "`{name}` v{version} is already confirmed; nothing is waiting on it. Nothing changed."
        )),
        _ => Ok(()),
    }
}

pub(crate) async fn may_answer(
    orch: &Orchestrator,
    job_id: &str,
    sender_run: Option<&str>,
    operator: bool,
) -> bool {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return false;
    };
    let owned = job_id.to_string();
    let parked = db
        .read(move |conn| {
            let job_id = owned.clone();
            Box::pin(
                async move { cairn_db::artifacts::pending_resume_gate_conn(conn, &job_id).await },
            )
        })
        .await
        .ok()
        .flatten();
    if parked.is_none() {
        return false;
    }
    if operator {
        return true;
    }
    let Some(run_id) = sender_run else {
        return false;
    };
    crate::execution::checkpoints::check_confirmation(
        orch,
        job_id,
        &crate::execution::checkpoints::Confirmer::AgentRun(run_id.to_string()),
    )
    .await
    .is_ok()
}

pub(crate) fn answer_with_feedback(
    orch: &Orchestrator,
    job_id: &str,
    message: &crate::messages::delivery::MessageRef,
) -> Option<crate::messages::delivery::NudgeOutcome> {
    let db = cairn_core_base::storage::run_db_blocking({
        let (dbs, job_id) = (orch.db.clone(), job_id.to_string());
        move || async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())
        }
    })
    .ok()?;
    let (labels, record) = match durable_suspend::steer_gate_feedback(orch, &db, job_id, message) {
        Ok(Some(claimed)) => claimed,
        Ok(None) => return None,
        Err(error) => {
            log::warn!("feedback to job {job_id}'s resume gate: {error}");
            return None;
        }
    };
    let closed = cairn_core_base::storage::run_db_blocking({
        let db = db.clone();
        move || async move { close_answered_review(&db, &record).await }
    });
    if let Err(error) = closed {
        log::warn!("closing the answered review of job {job_id}: {error}");
    }
    if let Err(error) = crate::execution::advancement::recompute_job(orch, job_id) {
        log::warn!("recompute after feedback to job {job_id}'s resume gate: {error}");
    }
    Some(crate::messages::delivery::NudgeOutcome::SupersededWait { labels })
}

async fn close_answered_review(db: &LocalDb, record: &Record) -> Result<(), String> {
    let Condition::ArtifactGate {
        artifact_job_id,
        output_name,
        version,
        ..
    } = record.condition.clone()
    else {
        return Ok(());
    };
    db.write(move |conn| {
        let (job_id, output_name) = (artifact_job_id.clone(), output_name.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM artifacts
                      WHERE job_id = ?1 AND output_name = ?2 AND version = ?3",
                    params![job_id.as_str(), output_name.as_str(), version],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(());
            };
            let artifact_id = row.text(0)?;
            drop(rows);
            let _ = cairn_db::stored_status::notifications::review_closed(
                conn,
                &artifact_id,
                chrono::Utc::now().timestamp(),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn claim_confirmed_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    artifact: &crate::models::Artifact,
) -> cairn_core_base::storage::DbResult<Option<(Record, String)>> {
    let resumes = {
        let mut rows = conn
            .query(
                "SELECT resumes_producer FROM artifacts WHERE id = ?1",
                params![artifact.id.as_str()],
            )
            .await?;
        match rows.next().await? {
            Some(row) => row.i64(0)? != 0,
            None => false,
        }
    };
    if !resumes {
        return Ok(None);
    }
    let answered = || {
        cairn_core_base::storage::DbError::internal(format!(
            "Nothing is waiting on v{} any more: its producer was already answered, so it was not confirmed.",
            artifact.version
        ))
    };
    let Some(record) = durable_suspend::pending_gate_record_conn(conn, job_id).await? else {
        return Err(answered());
    };
    let artifact_uri = match &record.condition {
        Condition::ArtifactGate {
            output_name,
            version,
            artifact_uri,
            ..
        } if artifact.output_name.as_deref() == Some(output_name.as_str())
            && *version == i64::from(artifact.version) =>
        {
            artifact_uri.clone()
        }
        _ => return Err(answered()),
    };
    let result = Answer::Confirmed {
        at: artifact.updated_at,
    }
    .render(&artifact_uri, artifact.version.into());
    if !durable_suspend::claim_pending_conn(conn, &record, &result).await? {
        return Err(answered());
    }
    Ok(Some((record, result)))
}

pub(crate) fn resume_confirmed(orch: &Orchestrator, record: Record, result: String) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let db = match cairn_core_base::routing::owning_db_for_job(&orch.db, &record.job_id).await {
            Ok(db) => db,
            Err(error) => {
                log::warn!("resuming confirmed resume gate {}: {error}", record.id);
                return;
            }
        };
        durable_suspend::drive_resolution(&orch, &db, &record, &result, true).await;
        if let Err(error) = crate::execution::advancement::recompute_job(&orch, &record.job_id) {
            log::warn!(
                "recompute after confirming resume gate {}: {error}",
                record.id
            );
        }
    });
}

async fn catch_up_feedback(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    record: &Record,
) -> bool {
    let since = record.created.div_euclid(1000);
    let job_id = record.job_id.clone();
    let waiting = db
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT key FROM attention_pushes
                          WHERE recipient = ?1 AND wake IN ('wake', 'interrupt')
                            AND key LIKE 'direct:%' AND delivered_event_id IS NULL
                            AND retired_at IS NULL AND created_at >= ?2
                          ORDER BY created_at, rowid",
                        params![job_id.as_str(), since],
                    )
                    .await?;
                let mut keys = Vec::new();
                while let Some(row) = rows.next().await? {
                    keys.push(row.text(0)?);
                }
                drop(rows);
                let mut found = Vec::new();
                for key in keys {
                    let Some(message_id) =
                        crate::orchestrator::attention_push::direct_message_id_from_key(&key)
                    else {
                        continue;
                    };
                    let mut rows = conn
                        .query(
                            "SELECT m.sender_name, m.sender_run_id, r.job_id FROM messages m
                               LEFT JOIN runs r ON r.id = m.sender_run_id WHERE m.id = ?1",
                            params![message_id],
                        )
                        .await?;
                    if let Some(row) = rows.next().await? {
                        found.push((
                            message_id.to_string(),
                            key.contains(":operator_message:"),
                            row.text(0)?,
                            row.opt_text(1)?,
                            row.opt_text(2)?,
                        ));
                    }
                }
                Ok(found)
            })
        })
        .await
        .unwrap_or_default();
    for (message_id, operator, sender_name, sender_run, sender_job) in waiting {
        if !may_answer(orch, &record.job_id, sender_run.as_deref(), operator).await {
            continue;
        }
        let from = match sender_job {
            Some(job) => crate::messages::delivery::node_uri_for_job(db, &job).await,
            None => None,
        }
        .unwrap_or(sender_name);
        let message = crate::messages::delivery::MessageRef { from, message_id };
        let (orch, job_id) = (orch.clone(), record.job_id.clone());
        let answered = tokio::task::spawn_blocking(move || {
            answer_with_feedback(&orch, &job_id, &message).is_some()
        })
        .await
        .unwrap_or(false);
        return answered;
    }
    false
}

pub(crate) fn changes_requested_result(
    condition: &Condition,
    message: &crate::messages::delivery::MessageRef,
) -> String {
    let (uri, version) = match condition {
        Condition::ArtifactGate {
            artifact_uri,
            version,
            ..
        } => (artifact_uri.as_str(), *version),
        _ => ("", 0),
    };
    serde_json::json!({
        "outcome": "changes_requested",
        "artifact": uri,
        "version": version,
        "from": message.from,
        "messageId": message.message_id,
        "note": format!("Your gate owner answered v{version} of {uri} with a message instead of confirming it; it is in your briefing. Revise and write the artifact again: the new version waits for confirmation the same way."),
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::approvals::testing::approvals_fixture;
    use crate::execution::approvals::{pending_approvals, review_state_conn, ApprovalScope};
    use crate::execution::checkpoints::{gated_chain_conn, validate_confirmable, Confirmability};

    const GATE_WAIT: &str = "w-gate";

    fn gate_record() -> Record {
        Record {
            id: GATE_WAIT.into(),
            job_id: "j-plan".into(),
            run_id: "r".into(),
            session_id: "s".into(),
            turn_id: "t".into(),
            tool_use_id: "call".into(),
            condition: Condition::ArtifactGate {
                artifact_job_id: "j-plan".into(),
                output_name: "proposal".into(),
                version: 1,
                artifact_uri: "cairn://p/prj/4/1/planner/proposal".into(),
            },
            deadline: None,
            created: 1,
        }
    }

    async fn parked_gate(name: &str) -> LocalDb {
        let db = approvals_fixture(name).await;
        let condition = serde_json::to_string(&gate_record().condition).unwrap();
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j-plan','claude','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
               VALUES('r','p','j-plan','s','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j-plan',1,'yielded','initial',1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
               VALUES ('g1','j-plan','proposal','{}',1,'proposal',0,1,500,500);",
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
             VALUES(?1,'j-plan','r','s','t','call',?2,'pending',1,'artifact_gate')",
            params![GATE_WAIT, condition],
        )
        .await
        .unwrap();
        db
    }

    async fn pending_ids(db: &LocalDb) -> Vec<String> {
        pending_approvals(db, ApprovalScope::Issues(vec!["i4".into()]))
            .await
            .unwrap()
            .into_iter()
            .map(|approval| approval.artifact_id)
            .collect()
    }

    #[tokio::test]
    async fn a_resume_gate_is_pending_only_while_its_write_is_parked() {
        let db = parked_gate("resume-gate-pending.db").await;
        assert_eq!(pending_ids(&db).await, vec!["g1"]);
        let chain = db
            .read(|conn| Box::pin(async move { gated_chain_conn(conn, "j-plan").await }))
            .await
            .unwrap();
        assert_eq!(chain.as_deref(), Some("proposal"));
        assert!(matches!(
            validate_confirmable(&db, "j-plan").await,
            Ok(Confirmability::Pending(_))
        ));

        db.execute(
            "UPDATE agent_waits SET state = 'resolved' WHERE id = ?1",
            params![GATE_WAIT],
        )
        .await
        .unwrap();
        assert!(
            pending_ids(&db).await.is_empty(),
            "answered: waits on no one"
        );
        assert!(
            !matches!(
                validate_confirmable(&db, "j-plan").await,
                Ok(Confirmability::Pending(_))
            ),
            "an answered resume-gate version is not a confirmable gate"
        );
        let state = db
            .read(|conn| {
                Box::pin(async move { review_state_conn(conn, "j-plan", Some("proposal")).await })
            })
            .await
            .unwrap();
        assert_eq!(
            state,
            Some(crate::execution::approvals::ReviewState::Answered { version: 1 })
        );
    }

    #[tokio::test]
    async fn the_review_shows_the_awaited_version_not_the_newest_write() {
        let db = parked_gate("resume-gate-review.db").await;
        db.execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
             VALUES ('n1','j-plan','notes','{}',3,'notes',1,900,900)",
            (),
        )
        .await
        .unwrap();
        let (shown, awaiting) = crate::execution::approvals::artifact_for_review(&db, "j-plan")
            .await
            .unwrap()
            .expect("an artifact to show");
        assert_eq!((shown.id.as_str(), awaiting), ("g1", true));

        db.execute(
            "UPDATE agent_waits SET state = 'resolved' WHERE id = ?1",
            params![GATE_WAIT],
        )
        .await
        .unwrap();
        let (shown, awaiting) = crate::execution::approvals::artifact_for_review(&db, "j-plan")
            .await
            .unwrap()
            .expect("an artifact to show");
        assert_eq!((shown.id.as_str(), awaiting), ("n1", false));
    }

    #[tokio::test]
    async fn the_parked_write_answers_confirmed_from_the_row() {
        let db = parked_gate("resume-gate-confirmed.db").await;
        db.execute(
            "UPDATE artifacts SET confirmed = 1, updated_at = 900 WHERE id = 'g1'",
            (),
        )
        .await
        .unwrap();
        let answer: Value =
            serde_json::from_str(&trigger(&db, &gate_record()).await.unwrap()).unwrap();
        assert_eq!(answer["outcome"], "confirmed");
        assert_eq!(answer["version"], 1);
        assert_eq!(answer["artifact"], "cairn://p/prj/4/1/planner/proposal");
    }

    #[tokio::test]
    async fn a_resolved_issue_closes_the_parked_write() {
        let db = parked_gate("resume-gate-closed.db").await;
        db.execute("UPDATE issues SET status = 'done'", ())
            .await
            .unwrap();
        let answer: Value =
            serde_json::from_str(&trigger(&db, &gate_record()).await.unwrap()).unwrap();
        assert_eq!(answer["outcome"], "closed");
        assert_eq!(answer["reason"], "its issue was resolved");
    }

    mod parked_path {
        use super::super::*;
        use crate::messages::delivery::MessageRef;
        use crate::runs::durable_suspend::testing::{
            await_wait_state, durable_env, register_warm, tool_results, wait_resolved_turns,
        };

        async fn parked(stored: bool) -> (Orchestrator, Record) {
            let (orch, mut record, _) = durable_env().await;
            record.condition = Condition::ArtifactGate {
                artifact_job_id: "job-1".into(),
                output_name: "proposal".into(),
                version: 1,
                artifact_uri: "cairn://p/prj/1/1/builder/proposal".into(),
            };
            record.deadline = None;
            durable_suspend::insert(&orch.db.local, &record)
                .await
                .unwrap();
            if stored {
                orch.db
                    .local
                    .execute(
                        "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
                         VALUES ('g1','job-1','proposal','{}',1,'proposal',0,1,5,5)",
                        (),
                    )
                    .await
                    .unwrap();
            }
            register_warm(&orch);
            (orch, record)
        }

        fn lead_snapshot() -> String {
            let nodes = serde_json::json!([
                {"id": "lead-node", "nodeType": "agent", "name": "Lead",
                 "position": {"x": 0, "y": 0}, "agentConfig": {"agentConfigId": "lead"}},
                {"id": "proposal-node", "nodeType": "artifact", "name": "Proposal",
                 "position": {"x": 0, "y": 100},
                 "artifactConfig": {"name": "proposal", "confirmPolicy": "user",
                                    "schema": {"type": "object"}}},
                {"id": "review-node", "nodeType": "agent", "name": "Review",
                 "position": {"x": 0, "y": 200}, "agentConfig": {"agentConfigId": "pr-review"}}
            ]);
            let edges = serde_json::json!([
                {"id": "self", "edgeType": "context", "sourceNodeId": "lead-node",
                 "sourceHandle": "context-self", "targetNodeId": "proposal-node",
                 "targetHandle": "context-in"},
                {"id": "ref", "edgeType": "context", "sourceNodeId": "proposal-node",
                 "sourceHandle": "context-out", "targetNodeId": "review-node",
                 "targetHandle": "context-ref"}
            ]);
            crate::models::ExecutionSnapshot::new(
                crate::models::RecipeSnapshot {
                    id: "lead".into(),
                    name: "Lead".into(),
                    description: None,
                    trigger: crate::models::RecipeTrigger::Manual,
                    nodes: serde_json::from_value(nodes).unwrap(),
                    edges: serde_json::from_value(edges).unwrap(),
                },
                Default::default(),
                Default::default(),
                crate::models::TriggerContext {
                    issue_id: Some("i".into()),
                    project_id: "p".into(),
                    trigger_type: crate::models::TriggerType::Manual,
                    event_payload: None,
                    initiated_via: None,
                },
            )
            .to_json()
            .unwrap()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn confirming_a_resume_gate_delivers_it_to_its_consumers() {
            let (orch, mut record, _) = durable_env().await;
            record.condition = Condition::ArtifactGate {
                artifact_job_id: "job-1".into(),
                output_name: "proposal".into(),
                version: 2,
                artifact_uri: "cairn://p/prj/1/1/builder/proposal".into(),
            };
            record.deadline = None;
            durable_suspend::insert(&orch.db.local, &record)
                .await
                .unwrap();
            let db = orch.db.local.clone();
            db.execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
                params![lead_snapshot()],
            )
            .await
            .unwrap();
            db.execute_script(
                "UPDATE jobs SET recipe_node_id = 'lead-node' WHERE id = 'job-1';
                 INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
                   VALUES ('g1','job-1','proposal','{\"content\":\"rule A\"}',1,'proposal',1,1,5,5),
                          ('g2','job-1','proposal','{\"content\":\"rule B\"}',2,'proposal',0,1,6,6);
                 INSERT INTO jobs (id,execution_id,recipe_node_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment)
                   VALUES ('job-2','e','review-node','i','p','Review','running',1,1,'review');
                 INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at)
                   VALUES ('session-2','job-2','open','handle-2',1,1);
                 INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at)
                   VALUES ('run-2','i','p','job-2','live','session-2',1,1);
                 INSERT INTO job_artifact_inputs (job_id, producer_job_id, output_name, version, updated_at)
                   VALUES ('job-2','job-1','proposal',1,1);",
            )
            .await
            .unwrap();
            register_warm(&orch);
            let held = || {
                db.query_one(
                    "SELECT version FROM job_artifact_inputs WHERE job_id = 'job-2'",
                    (),
                    |row| row.i64(0),
                )
            };
            let delivered = || {
                db.query_all(
                    "SELECT m.content FROM messages m
                       JOIN message_recipients mr ON mr.message_id = m.id
                      WHERE mr.recipient_run_id = 'run-2'",
                    (),
                    |row| row.text(0),
                )
            };

            assert_eq!(
                crate::execution::artifact_revisions::deliver_artifact_revision(
                    &orch,
                    "job-1",
                    "proposal",
                    &[]
                )
                .await,
                Ok(0),
                "a pending version is delivered to nobody"
            );
            assert_eq!(held().await.unwrap(), 1);
            assert!(delivered().await.unwrap().is_empty());

            let confirmed =
                crate::execution::checkpoints::confirm_artifact(&orch, &db, "job-1", None, None)
                    .await;
            assert!(confirmed.is_ok(), "the parked version confirms");
            assert_eq!(held().await.unwrap(), 2);
            let messages = delivered().await.unwrap();
            assert_eq!(messages.len(), 1, "{messages:?}");
            assert!(
                messages[0].contains("is now version 2")
                    && messages[0].contains("rule B")
                    && !messages[0].contains("awaiting confirmation"),
                "{}",
                messages[0]
            );
        }

        async fn confirm(orch: &Orchestrator) -> Result<Option<(Record, String)>, String> {
            orch.db
                .local
                .write(|conn| {
                    Box::pin(async move {
                        let artifact = crate::execution::checkpoints::confirm_latest_artifact_conn(
                            conn, "job-1", None,
                        )
                        .await?;
                        claim_confirmed_conn(conn, "job-1", &artifact).await
                    })
                })
                .await
                .map_err(|error| error.to_string())
        }

        async fn feedback(orch: &Orchestrator) -> Option<Vec<String>> {
            let (orch, db) = (orch.clone(), orch.db.local.clone());
            tokio::task::spawn_blocking(move || {
                durable_suspend::steer_gate_feedback(
                    &orch,
                    &db,
                    "job-1",
                    &MessageRef {
                        from: "cairn://p/prj/lead".into(),
                        message_id: "msg-1".into(),
                    },
                )
                .unwrap()
                .map(|(labels, _)| labels)
            })
            .await
            .unwrap()
        }

        async fn the_one_answer(orch: &Orchestrator) -> String {
            await_wait_state(orch, "wait-1", "resolved").await;
            let results = tool_results(orch).await;
            assert_eq!(results.len(), 1, "one answer for the call: {results:?}");
            assert_eq!(wait_resolved_turns(orch).await.len(), 1, "one continuation");
            results[0].1.clone()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_confirmation_resumes_the_parked_write_once() {
            let (orch, parked) = parked(true).await;
            let (record, result) = confirm(&orch).await.unwrap().expect("a resume gate");
            resume_confirmed(&orch, record, result);
            let answer = the_one_answer(&orch).await.to_string();
            assert!(answer.contains("confirmed"), "{answer}");
            let resumed = orch
                .db
                .local
                .query_one(
                    "SELECT session_id, job_id FROM turns WHERE start_reason = 'wait_resolved'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(resumed, (parked.session_id, parked.job_id));
            assert!(feedback(&orch).await.is_none(), "nothing is left to answer");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_confirmation_aimed_at_another_gate_is_refused() {
            use crate::execution::checkpoints::{
                confirm_gated_artifact_as, ConfirmTarget, Confirmed, Confirmer,
            };
            let (orch, _) = parked(true).await;
            orch.db
                .local
                .execute(
                    "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
                     VALUES ('n1','job-1','notes','{}',1,'notes',0,1,4,4)",
                    (),
                )
                .await
                .unwrap();
            let operator = Confirmer::Operator(cairn_common::identity::PrincipalRef::Machine {
                device_id: "desk".into(),
            });
            let stale_shown = ConfirmTarget {
                artifact_id: Some("n1".into()),
                ..ConfirmTarget::default()
            };
            let stale_chain = ConfirmTarget {
                version: Some(1),
                chain: Some("notes".into()),
                artifact_id: None,
            };
            for stale in [stale_shown, stale_chain] {
                assert!(
                    confirm_gated_artifact_as(&orch, "job-1", &operator, stale.clone())
                        .await
                        .is_err(),
                    "{stale:?}"
                );
            }
            let unconfirmed: i64 = orch
                .db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM artifacts WHERE confirmed = 0",
                    (),
                    |r| r.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(unconfirmed, 2, "nothing was confirmed");

            let shown = ConfirmTarget {
                artifact_id: Some("g1".into()),
                ..ConfirmTarget::default()
            };
            assert!(matches!(
                confirm_gated_artifact_as(&orch, "job-1", &operator, shown).await,
                Ok(Confirmed::Now { version: 1 })
            ));
            let answer = the_one_answer(&orch).await;
            assert!(answer.contains("confirmed"), "{answer}");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn feedback_first_refuses_the_confirmation() {
            let (orch, _) = parked(true).await;
            assert!(feedback(&orch).await.is_some());
            assert!(confirm(&orch).await.is_err());
            let answer = the_one_answer(&orch).await.to_string();
            assert!(answer.contains("changes_requested"), "{answer}");
            let confirmed: i64 = orch
                .db
                .local
                .query_one("SELECT confirmed FROM artifacts WHERE id='g1'", (), |r| {
                    r.i64(0)
                })
                .await
                .unwrap();
            assert_eq!(confirmed, 0);
        }

        async fn subscribe_gate_owner(db: &LocalDb) {
            db.execute_script(
                "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at)
                   VALUES ('parent','p',2,'Parent','active',1,1);
                 INSERT INTO jobs (id,project_id,issue_id,node_name,status,created_at,updated_at,uri_segment)
                   VALUES ('job-filer','p','parent','Coordinator','running',1,1,'coordinator');
                 INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at)
                   VALUES ('session-filer','job-filer','open','handle-filer',1,1);
                 INSERT INTO turns (id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                   VALUES ('turn-filer','session-filer','job-filer',1,'running','initial',1,1);
                 UPDATE jobs SET current_session_id = 'session-filer', current_turn_id = 'turn-filer'
                  WHERE id = 'job-filer';
                 UPDATE issues SET parent_issue_id = 'parent', parent_job_id = 'job-filer' WHERE id = 'i';
                 INSERT INTO wake_subscriptions (id, job_id, source_kind, source_ref, state, created_by,
                                                 created_at, updated_at, one_shot)
                   VALUES ('sub-filer','job-filer','issue','cairn://p/prj/1','active','agent',1,1,0);",
            )
            .await
            .unwrap();
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn the_last_of_park_and_batch_cancellation_wakes_for_the_reopened_gate() {
            for cancel_first in [false, true] {
                let (orch, mut record, _) = durable_env().await;
                let db = &orch.db.local;
                subscribe_gate_owner(db).await;
                db.execute_script(
                    "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment,parent_job_id)
                       VALUES ('child','e','i','p','Child','running',1,1,'child','job-1');
                     INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
                       VALUES ('mr','job-1','p','i','PR','feature','main','open',1,1);
                     INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,confirmed,resumes_producer,created_at,updated_at)
                       VALUES ('g1','job-1','proposal','{}',1,'proposal',0,1,5,5),
                              ('g2','job-1','proposal','{}',2,'proposal',0,1,6,6),
                              ('pr','job-1','create-pr','{}',1,'create-pr',1,0,5,5);
                     INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
                       VALUES ('old-turn','session-1','run-1','job-1',2,'complete','initial',1,1);",
                ).await.unwrap();
                record.condition = Condition::ArtifactGate {
                    artifact_job_id: "job-1".into(),
                    output_name: "proposal".into(),
                    version: 2,
                    artifact_uri: "cairn://p/prj/1/1/builder/proposal".into(),
                };
                record.deadline = None;
                let sibling = Record {
                    id: "wait-2".into(),
                    tool_use_id: "tool-2".into(),
                    turn_id: "old-turn".into(),
                    ..durable_suspend::testing::run_batch_record(&record, false)
                };
                if cancel_first {
                    durable_suspend::insert(db, &sibling).await.unwrap();
                }
                let handoff = durable_suspend::suspend(&orch, db, &record).await.unwrap();
                if !cancel_first {
                    durable_suspend::insert(db, &sibling).await.unwrap();
                }
                if cancel_first {
                    Admitted {
                        handoff,
                        record: record.clone(),
                        db: db.clone(),
                    }
                    .start(&orch);
                } else {
                    assert!(handoff.parked().await);
                }

                let evaluate = || {
                    crate::orchestrator::lifecycle::review_push::evaluate_resume_gate(
                        &orch, "i", "job-1",
                    )
                };
                let reviews = || {
                    db.query_all(
                        "SELECT content_ref, fingerprint FROM attention_pushes
                      WHERE recipient = 'job-filer' AND key = 'review:cairn://p/prj/1'",
                        (),
                        |row| Ok((row.text(0)?, row.text(1)?)),
                    )
                };
                if !cancel_first {
                    evaluate().await;
                    assert!(reviews().await.unwrap().is_empty());
                    durable_suspend::testing::supersede_test_batch(&orch, &record).await;
                }
                assert!(durable_suspend::was_cancelled(db, &sibling.id).await);
                tokio::time::timeout(Duration::from_secs(10), async {
                    while reviews().await.unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("the committed edge wakes the gate owner");
                tokio::join!(evaluate(), evaluate());
                assert_eq!(
                    reviews().await.unwrap(),
                    [(
                        "cairn://p/prj/1/1/builder/proposal".to_string(),
                        "artifact:2:6".to_string(),
                    )]
                );
                assert_eq!(
                    db.query_opt_text("SELECT status FROM jobs WHERE id = 'child'", ())
                        .await
                        .unwrap()
                        .as_deref(),
                    Some("running")
                );
            }
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_sibling_settling_beside_the_gate_wakes_its_gate_owner() {
            let (orch, record) = parked(true).await;
            let db = orch.db.local.clone();
            subscribe_gate_owner(&db).await;
            let sibling = Record {
                id: "wait-2".into(),
                tool_use_id: "tool-2".into(),
                condition: Condition::Duration,
                deadline: Some(chrono::Utc::now().timestamp_millis() - 1000),
                ..record
            };
            durable_suspend::insert(&db, &sibling).await.unwrap();
            let reviews = || {
                db.query_all(
                    "SELECT COALESCE(fingerprint, '') FROM attention_pushes
                      WHERE recipient = 'job-filer' AND key = 'review:cairn://p/prj/1'",
                    (),
                    |row| row.text(0),
                )
            };
            crate::orchestrator::lifecycle::evaluate_review_readiness(&orch, "i").await;
            assert!(
                reviews().await.unwrap().is_empty(),
                "a batch beside the gate is work in flight"
            );

            durable_suspend::drive_resolution(
                &orch,
                &db,
                &sibling,
                r#"{"outcome":"elapsed"}"#,
                false,
            )
            .await;
            let announced = match tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let found = reviews().await.unwrap();
                    if !found.is_empty() {
                        return found;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            {
                Ok(found) => found,
                Err(_) => {
                    let waits = db
                        .query_all("SELECT id, state FROM agent_waits ORDER BY id", (), |row| {
                            Ok((row.text(0)?, row.text(1)?))
                        })
                        .await
                        .unwrap();
                    crate::orchestrator::lifecycle::evaluate_review_readiness(&orch, "i").await;
                    panic!(
                        "the stand-down woke no one; waits {waits:?}; a direct evaluation now gives {:?}",
                        reviews().await.unwrap()
                    );
                }
            };
            assert_eq!(announced.len(), 1, "{announced:?}");
            assert!(announced[0].starts_with("artifact:1:"), "{announced:?}");
            let gate: String = db
                .query_one(
                    "SELECT state FROM agent_waits WHERE id = 'wait-1'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(gate, "pending", "the gate still waits on its owner");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_competing_write_cannot_park_beside_the_first() {
            let (orch, record) = parked(true).await;
            let second = Record {
                id: "wait-2".into(),
                tool_use_id: "tool-2".into(),
                ..record
            };
            assert!(durable_suspend::insert(&orch.db.local, &second)
                .await
                .is_err());
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn reconciliation_finds_a_confirmation_made_while_down() {
            let (orch, _) = parked(true).await;
            orch.db
                .local
                .execute("UPDATE artifacts SET confirmed = 1 WHERE id = 'g1'", ())
                .await
                .unwrap();
            durable_suspend::reconcile(&orch).await;
            let answer = the_one_answer(&orch).await.to_string();
            assert!(answer.contains("confirmed"), "{answer}");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn reconciliation_closes_a_wait_whose_version_was_never_stored() {
            let (orch, _) = parked(false).await;
            durable_suspend::reconcile(&orch).await;
            let answer = the_one_answer(&orch).await.to_string();
            assert!(answer.contains("never stored"), "{answer}");
        }
    }

    #[tokio::test]
    async fn a_resolver_stands_down_when_the_wait_was_answered_elsewhere() {
        let db = parked_gate("resume-gate-elsewhere.db").await;
        db.execute(
            "UPDATE agent_waits SET state = 'resolving' WHERE id = ?1",
            params![GATE_WAIT],
        )
        .await
        .unwrap();
        assert!(trigger(&db, &gate_record()).await.is_err());
    }

    #[test]
    fn a_write_call_is_matched_by_the_artifact_name_it_writes() {
        let input = serde_json::json!({"changes": [
            {"target": "cairn:~/proposal", "mode": "patch", "payload": {"content": "x"}}
        ]});
        assert!(writes_named_artifact("write", &input, "proposal"));
        assert!(writes_named_artifact(
            "mcp__cairn__write",
            &input,
            "proposal"
        ));
        assert!(!writes_named_artifact("write", &input, "plan"));
        let canonical = serde_json::json!({"changes": [
            {"target": "cairn://p/prj/1/1/lead/proposal", "mode": "create", "payload": {}}
        ]});
        assert!(writes_named_artifact("write", &canonical, "proposal"));
        let append = serde_json::json!({"changes": [
            {"target": "cairn:~/proposal", "mode": "append", "payload": {}}
        ]});
        assert!(!writes_named_artifact("write", &append, "proposal"));
    }
}
