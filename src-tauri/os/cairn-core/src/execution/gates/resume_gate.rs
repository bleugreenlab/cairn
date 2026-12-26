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

#[doc(hidden)]
pub fn writes_named_artifact(tool: &str, input: &Value, name: &str) -> bool {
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

#[doc(hidden)]
pub async fn trigger(db: &LocalDb, record: &Record) -> Result<String, String> {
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

#[cfg(feature = "test-utils")]
pub async fn claim_confirmed_conn_for_test(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    artifact: &crate::models::Artifact,
) -> cairn_core_base::storage::DbResult<Option<(Record, String)>> {
    claim_confirmed_conn(conn, job_id, artifact).await
}

#[cfg(feature = "test-utils")]
pub fn resume_confirmed_for_test(orch: &Orchestrator, record: Record, result: String) {
    resume_confirmed(orch, record, result)
}

#[cfg(feature = "test-utils")]
impl Admitted {
    pub fn for_test(
        record: Record,
        handoff: durable_suspend::ParkHandoff,
        db: std::sync::Arc<LocalDb>,
    ) -> Self {
        Self {
            record,
            handoff,
            db,
        }
    }
}
