use crate::models::JobStatus;
use cairn_common::protocol::CallbackResponse;
use cairn_core_base::storage::events::history::{EventFilter, HistoryError, HistoryReader};
use cairn_core_base::storage::{LocalDb, RowExt};

use super::common::{latest_run_for_job, select_optional_text};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum TaskOutcome {
    Succeeded,
    Failed,
    Cancelled,
    Unsettled,
}

#[doc(hidden)]
pub fn classify_task_outcome(job_status: Option<&str>, run_status: Option<&str>) -> TaskOutcome {
    let job_status = job_status.and_then(|status| status.parse::<JobStatus>().ok());
    if let Some(status) = job_status.filter(JobStatus::is_terminal) {
        return match status {
            JobStatus::Complete => TaskOutcome::Succeeded,
            JobStatus::Cancelled => TaskOutcome::Cancelled,
            _ => TaskOutcome::Failed,
        };
    }
    match run_status {
        Some("failed") | Some("crashed") => TaskOutcome::Failed,
        _ => TaskOutcome::Unsettled,
    }
}

#[doc(hidden)]
pub async fn task_has_settled(db: &LocalDb, job_id: &str) -> bool {
    let job_status = select_optional_text(db, "SELECT status FROM jobs WHERE id = ?1", job_id)
        .await
        .ok()
        .flatten();
    let run_status = match latest_run_for_job(db, job_id).await.ok().flatten() {
        Some(run_id) => select_optional_text(db, "SELECT status FROM runs WHERE id = ?1", &run_id)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    classify_task_outcome(job_status.as_deref(), run_status.as_deref()) != TaskOutcome::Unsettled
        || super::operator_park::current_park(db, job_id)
            .await
            .is_some()
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum TaskResult {
    Returned {
        content: String,
    },
    EndedWithoutReturn {
        last_message: Option<String>,
        asked: bool,
        cut: Option<cairn_db::job_head::CutTurns>,
    },
    Failed {
        partial: Option<String>,
        cause: Option<FailureCause>,
    },
    Cancelled {
        partial: Option<String>,
    },
    Stopped {
        stop: super::spawner_stop::TaskStopRecord,
        partial: Option<String>,
        last_message: Option<String>,
    },
    Parked {
        park: super::operator_park::OperatorPark,
        partial: Option<String>,
        last_message: Option<String>,
    },
    Unsettled {
        job_status: Option<String>,
        run_status: Option<String>,
        partial: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct FailureCause {
    pub text: String,
    pub(super) launch: bool,
    pub(super) retry_terminal: bool,
}

const LAUNCH_FAILURE_EXIT_REASONS: [&str; 3] = [
    "job_preparation_failed",
    "session_start_failed",
    crate::orchestrator::lifecycle::LAUNCH_ATTACH_FAILED_EXIT_REASON,
];

async fn recorded_failure_cause(
    db: &LocalDb,
    run_id: Option<&str>,
    workflow: bool,
) -> Option<FailureCause> {
    let (message, exit_reason) = db
        .query_opt(
            "SELECT error_message, exit_reason FROM runs WHERE id = ?1",
            (run_id?.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .ok()
        .flatten()?;
    let launch = exit_reason
        .as_deref()
        .is_some_and(|reason| LAUNCH_FAILURE_EXIT_REASONS.contains(&reason));
    let retry_terminal = exit_reason
        .as_deref()
        .is_some_and(crate::orchestrator::lifecycle::is_codex_retry_terminal_reason);
    let message = message?;
    let text = if workflow && !launch && !retry_terminal {
        cairn_common::security::stderr_tail::sanitize_diagnostic(&message)
    } else {
        cairn_core_base::security::sanitize::failure_cause(&message)?
    };
    Some(FailureCause {
        text,
        launch,
        retry_terminal,
    })
}

pub(crate) async fn recorded_terminal_retry_notice(
    db: &LocalDb,
    job_id: &str,
    run_id: Option<&str>,
) -> Option<String> {
    let latest_run;
    let run_id = match run_id {
        Some(id) => id,
        None => {
            latest_run = latest_run_for_job(db, job_id).await.ok().flatten()?;
            &latest_run
        }
    };
    let cause = recorded_failure_cause(db, Some(run_id), false).await?;
    cause.retry_terminal.then_some(cause.text)
}

#[doc(hidden)]
pub async fn task_result(
    db: &LocalDb,
    job_id: &str,
    artifact_name: &str,
) -> Result<TaskResult, HistoryError> {
    let (job_status, abandoned) = db
        .query_opt(
            "SELECT status, return_abandoned_at IS NOT NULL FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.i64(1)? != 0)),
        )
        .await
        .ok()
        .flatten()
        .map_or((None, false), |(status, abandoned)| {
            (Some(status), abandoned)
        });
    let run_id = latest_run_for_job(db, job_id).await.ok().flatten();
    let run_status = match run_id.as_deref() {
        Some(run_id) => select_optional_text(db, "SELECT status FROM runs WHERE id = ?1", run_id)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let outcome = classify_task_outcome(job_status.as_deref(), run_status.as_deref());

    let artifact = match latest_nonempty_artifact_content(db, job_id, Some(artifact_name)).await {
        Some(content) => Some(content),
        None => latest_nonempty_artifact_content(db, job_id, None).await,
    };
    let last_message = || async {
        match run_id.as_deref() {
            Some(run_id) => latest_nonempty_assistant_content(db, run_id).await,
            None => Ok(None),
        }
    };

    let cut = || async {
        let job_id = job_id.to_string();
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(
                async move { cairn_db::job_head::ended_on_cut_turns_conn(conn, &job_id).await },
            )
        })
        .await
        .inspect_err(|error| log::warn!("could not read whether task {job_id} was cut: {error}"))
        .ok()
        .flatten()
    };

    Ok(match (outcome, artifact) {
        (TaskOutcome::Succeeded, Some(content)) => TaskResult::Returned { content },
        (TaskOutcome::Succeeded, None) => TaskResult::EndedWithoutReturn {
            last_message: last_message().await?,
            asked: false,
            cut: cut().await,
        },
        (TaskOutcome::Failed, partial) => {
            let cause = recorded_failure_cause(
                db,
                run_id.as_deref(),
                crate::execution::jobs::is_workflow_job(db, job_id)
                    .await
                    .unwrap_or(false),
            )
            .await;
            if abandoned && partial.is_none() && !cause.as_ref().is_some_and(|c| c.retry_terminal) {
                TaskResult::EndedWithoutReturn {
                    last_message: last_message().await?,
                    asked: true,
                    cut: cut().await,
                }
            } else {
                TaskResult::Failed { partial, cause }
            }
        }
        (TaskOutcome::Cancelled, partial) => {
            match super::spawner_stop::task_stop_record(db, job_id).await {
                Some(stop) => TaskResult::Stopped {
                    stop,
                    partial,
                    last_message: last_message().await?,
                },
                None => TaskResult::Cancelled { partial },
            }
        }
        (TaskOutcome::Unsettled, partial) => {
            match super::operator_park::current_park(db, job_id).await {
                Some(park) => TaskResult::Parked {
                    park,
                    partial,
                    last_message: last_message().await?,
                },
                None => TaskResult::Unsettled {
                    job_status,
                    run_status,
                    partial,
                },
            }
        }
    })
}

pub(super) fn render_task_result(
    title: &str,
    task_uri: Option<&str>,
    result: &TaskResult,
) -> String {
    match result {
        TaskResult::Returned { content } => content.clone(),
        TaskResult::EndedWithoutReturn {
            last_message,
            asked,
            cut: Some(cuts),
        } => {
            use crate::messages::cut_turn::{
                asked_for_result, cut_by, what_happened, what_next, NOTHING_CONTINUED,
            };
            if let Some(explanation) = crate::messages::cut_turn::retry_explanation(cuts) {
                return format!(
                    "Task '{title}' returned no result. {explanation} Its last message was: {}.",
                    last_message.as_deref().unwrap_or("none"),
                );
            }
            let asked = if *asked {
                format!(" {}", asked_for_result(cuts))
            } else {
                String::new()
            };
            format!(
                "Task '{title}' returned no result because {}, not because it failed at the \
                 work: {}{asked}, {NOTHING_CONTINUED}. {} Its last message was: {}.",
                cut_by(cuts),
                what_happened(cuts),
                what_next(task_uri),
                last_message.as_deref().unwrap_or("none"),
            )
        }
        TaskResult::EndedWithoutReturn {
            last_message,
            asked,
            cut: None,
        } => {
            let mut text = format!(
                "Task '{title}' ended without returning a result ({}). Its last message was: {}.",
                if *asked { "asked once" } else { "not asked" },
                last_message.as_deref().unwrap_or("none"),
            );
            if let Some(uri) = task_uri {
                text.push_str(&format!(" Read it at {uri}."));
            }
            text
        }
        TaskResult::Failed { partial, cause } => {
            let detail = match cause {
                None => "The agent encountered an error.".to_string(),
                Some(FailureCause {
                    text,
                    retry_terminal: true,
                    ..
                }) => {
                    if partial.is_none() {
                        format!("The task returned no result. {text}")
                    } else {
                        text.clone()
                    }
                }
                Some(FailureCause {
                    text,
                    launch: false,
                    ..
                }) => format!("It stopped on this error: {text}"),
                Some(FailureCause {
                    text, launch: true, ..
                }) => format!(
                    "It never reached its work: Cairn could not launch it. This is an \
                     infrastructure failure, not a failure of the task's own work. The \
                     recorded reason: {text}"
                ),
            };
            failure_text(title, "failed", &detail, task_uri, partial.as_deref())
        }
        TaskResult::Cancelled { partial } => failure_text(
            title,
            "was cancelled",
            "The task was stopped before it finished.",
            task_uri,
            partial.as_deref(),
        ),
        TaskResult::Stopped {
            stop,
            partial,
            last_message,
        } => {
            let mut text = format!(
                "Task '{title}' was stopped before it finished, {}. It did not return a \
                 result, so nothing below is its answer.",
                stop.describe()
            );
            if let Some(uri) = task_uri {
                text.push_str(&format!("\n\nRead it at {uri}."));
            }
            text.push_str(&format!(
                "\n\nIts last message was: {}",
                last_message.as_deref().unwrap_or("none")
            ));
            if let Some(partial) = partial {
                text.push_str(&format!("\n\nPartial result it had written:\n\n{partial}"));
            }
            text
        }
        TaskResult::Parked {
            park,
            partial,
            last_message,
        } => {
            let mut text = format!(
                "Task '{title}' was {}. It is parked, not finished, and has returned no result, \
                 so nothing below is its answer.",
                park.stopped()
            );
            if let Some(uri) = task_uri {
                text.push_str(&format!("\n\nRead it at {uri}."));
            }
            text.push_str(&format!(
                "\n\nIts last message was: {}",
                last_message.as_deref().unwrap_or("none")
            ));
            if let Some(partial) = partial {
                text.push_str(&format!("\n\nPartial result it had written:\n\n{partial}"));
            }
            text.push_str("\n\n");
            text.push_str(&super::operator_park::parked_choices(task_uri));
            text
        }
        TaskResult::Unsettled {
            job_status,
            run_status,
            partial,
        } => {
            let statuses = format!(
                "job: {}, run: {}",
                job_status.as_deref().unwrap_or("unknown"),
                run_status.as_deref().unwrap_or("unknown"),
            );
            match partial {
                Some(content) => format!(
                    "Task '{title}' has not settled yet ({statuses}). What it has written so far:\n\n{content}"
                ),
                None => format!("Task '{title}' has not settled ({statuses})."),
            }
        }
    }
}

#[doc(hidden)]
pub async fn build_task_callback_response(
    db: &LocalDb,
    job_id: &str,
    title: &str,
    artifact_name: &str,
) -> CallbackResponse {
    let result = match task_result(db, job_id, artifact_name).await {
        Ok(result) => result,
        Err(error) => {
            return CallbackResponse {
                result: format!("Cannot read result for task '{title}': {error}"),
                ..Default::default()
            };
        }
    };
    let home = cairn_core_base::jobs::queries::home_uri_for_job(db, job_id)
        .await
        .ok()
        .flatten();
    CallbackResponse {
        result: render_task_result(title, home.as_deref(), &result),
        artifact_uri: home.map(|home| format!("{home}/artifact")),
        ..Default::default()
    }
}

fn failure_text(
    title: &str,
    verb: &str,
    detail: &str,
    task_uri: Option<&str>,
    artifact: Option<&str>,
) -> String {
    let mut text = format!("Task '{title}' {verb}.\n\n{detail}");
    if let Some(uri) = task_uri {
        text.push_str(&format!("\n\nRead it at {uri}."));
    }
    if let Some(artifact) = artifact {
        text.push_str(&format!("\n\nPartial result it had written:\n\n{artifact}"));
    }
    text
}

pub(super) async fn task_artifact_uri(db: &LocalDb, task_job_id: &str) -> Option<String> {
    let home = cairn_core_base::jobs::queries::home_uri_for_job(db, task_job_id)
        .await
        .ok()
        .flatten()?;
    Some(format!("{home}/artifact"))
}

fn normalize_result_text(text: String) -> Option<String> {
    if text.trim().is_empty() {
        None
    } else {
        Some(text)
    }
}

#[doc(hidden)]
pub fn parse_nonempty_artifact_content(data_json: &str) -> Option<String> {
    let data: serde_json::Value = serde_json::from_str(data_json).ok()?;
    if let Some(content) = data.get("content").and_then(|value| value.as_str()) {
        return normalize_result_text(content.to_string());
    }
    match &data {
        serde_json::Value::Object(map) if !map.is_empty() => serde_json::to_string_pretty(&data)
            .ok()
            .and_then(normalize_result_text),
        _ => None,
    }
}

fn parse_nonempty_assistant_content(data_json: &str) -> Option<String> {
    serde_json::from_str::<crate::agent_process::stream::TranscriptEvent>(data_json)
        .ok()
        .and_then(|event| event.content)
        .and_then(normalize_result_text)
}

async fn latest_nonempty_artifact_content(
    db: &LocalDb,
    job_id: &str,
    artifact_type: Option<&str>,
) -> Option<String> {
    let job_id = job_id.to_string();
    let artifact_type = artifact_type.map(str::to_string);
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = if let Some(artifact_type) = artifact_type.as_deref() {
                conn.query(
                    "
                    SELECT data FROM artifacts
                    WHERE job_id = ?1 AND artifact_type = ?2
                    ORDER BY version DESC
                    LIMIT 10
                    ",
                    (job_id.as_str(), artifact_type),
                )
                .await?
            } else {
                conn.query(
                    "
                    SELECT data FROM artifacts
                    WHERE job_id = ?1
                    ORDER BY version DESC
                    LIMIT 10
                    ",
                    (job_id.as_str(),),
                )
                .await?
            };
            let mut data = Vec::new();
            while let Some(row) = rows.next().await? {
                data.push(row.text(0)?);
            }
            Ok(data)
        })
    })
    .await
    .ok()
    .and_then(|rows| {
        rows.into_iter()
            .filter_map(|data_json| parse_nonempty_artifact_content(&data_json))
            .next()
    })
}

#[doc(hidden)]
pub async fn latest_nonempty_assistant_content(
    db: &LocalDb,
    run_id: &str,
) -> Result<Option<String>, HistoryError> {
    let page = HistoryReader::new(db)
        .run_events_window(
            run_id,
            i64::MAX,
            i64::MIN,
            20,
            EventFilter::types(&["assistant"]),
        )
        .await?;
    Ok(page
        .rows
        .into_iter()
        .find_map(|row| parse_nonempty_assistant_content(&row.event.data)))
}
