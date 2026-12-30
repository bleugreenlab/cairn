use super::*;
use crate::wakes::measurement_host::{MeasurementRuntime, ReadingHost};
use crate::wakes::rebuild::{current_boot, Containment, RunnerBoot};
use cairn_db::storage::{DbError, RowExt};
use cairn_db::turso::params;
use cairn_domain::DeliveryUrgency;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureFiring {
    Delivered,
    Closed,
    Gone,
    Waiting,
}

pub(super) enum Recipient {
    Run { job_id: String, run_id: String },
    Waiting,
    Closed,
    Gone,
}

pub(super) async fn thread_recipient_conn(
    readings: &dyn ReadingHost,
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> Result<Recipient, DbError> {
    let mut rows = conn
        .query(
            "SELECT status FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    if status.as_deref() != Some("active") {
        return Ok(Recipient::Closed);
    }
    let job_id = readings.ensure_thread_session(conn, thread_id).await?;
    let mut runs = conn
        .query(
            "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
            params![job_id.as_str()],
        )
        .await?;
    let run_id = runs.next().await?.map(|row| row.text(0)).transpose()?;
    Ok(match run_id {
        Some(run_id) => Recipient::Run { job_id, run_id },
        None => Recipient::Waiting,
    })
}

pub async fn fire_due_measures(runtime: &MeasurementRuntime, now: i64) -> Result<bool, String> {
    let mut waiting = false;
    let mut first_error = None;
    for measure in due_measures(&runtime.private_db, now).await? {
        match fire_wake_measure(runtime, &measure, now).await {
            Ok(MeasureFiring::Waiting) => waiting = true,
            Ok(_) => {}
            Err(error) => {
                log::error!("Failed to fire wake measure '{}': {error}", measure.id);
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(waiting),
    }
}

pub async fn fire_wake_measure(
    runtime: &MeasurementRuntime,
    measure: &WakeMeasure,
    now: i64,
) -> Result<MeasureFiring, String> {
    if measure.live_target.is_some() && measure.live_at.is_none() {
        return Ok(MeasureFiring::Waiting);
    }
    if measure.validation == MeasureValidation::Pending {
        if let Some(issue) = measure.issue_uri.as_deref() {
            match issue_deployment(runtime, issue, None, &*runtime.host.containment()).await? {
                IssueDeployment::Open { .. } => return Ok(MeasureFiring::Waiting),
                IssueDeployment::Closed(reason) => {
                    return if report_validation_failure(runtime, measure, &reason, true).await? {
                        Ok(MeasureFiring::Closed)
                    } else {
                        Ok(MeasureFiring::Waiting)
                    };
                }
                _ => {}
            }
        }
    }
    let db = runtime.private_db.clone();
    let (id, thread_id) = (measure.id.clone(), measure.home_id.clone());
    let readings = runtime.readings.clone();
    let recipient = db
        .write(move |conn| {
            let (id, thread_id) = (id.clone(), thread_id.clone());
            let readings = readings.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state FROM wake_measures WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                let state = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if state.as_deref() != Some("pending") {
                    return Ok(Recipient::Gone);
                }
                let recipient = thread_recipient_conn(&*readings, conn, &thread_id).await?;
                if matches!(recipient, Recipient::Closed) {
                    conn.execute(
                        "UPDATE wake_measures SET state = 'fired', outcome = 'closed', \
                         fired_at = ?1, updated_at = ?1 WHERE id = ?2",
                        params![now, id.as_str()],
                    )
                    .await?;
                }
                Ok(recipient)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let (job_id, run_id) = match recipient {
        Recipient::Run { job_id, run_id } => (job_id, run_id),
        Recipient::Waiting => return Ok(MeasureFiring::Waiting),
        Recipient::Closed => return Ok(MeasureFiring::Closed),
        Recipient::Gone => return Ok(MeasureFiring::Gone),
    };

    let request = thread_read_request(&run_id);
    let result = runtime
        .host
        .read_measure(&request, &measure.read_uri())
        .await;
    let unstamped = current_boot().is_some_and(|boot| boot.source_commit.is_none());
    let report = render_report(measure, &result, unstamped);
    let mut content = report.clone();
    if let Some(issue) = measure.issue_uri.as_deref() {
        let note = match comment_on_issue(runtime, &request, issue, &report).await {
            Ok(()) => format!("Recorded as a comment on {issue}."),
            Err(error) => format!("Recording this on {issue} failed: {error}"),
        };
        content.push_str("\n\n");
        content.push_str(&note);
    }

    let outcome = if result.failed { "error" } else { "rows" };
    let (id, push_job, push_run) = (measure.id.clone(), job_id.clone(), run_id);
    let delivered = db
        .write(move |conn| {
            let (id, job_id, run_id, content) = (
                id.clone(),
                push_job.clone(),
                push_run.clone(),
                content.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state FROM wake_measures WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                let state = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if state.as_deref() != Some("pending") {
                    return Ok(false);
                }
                let push_key = format!("measure:{id}");
                crate::direct::insert_system_direct_push_with_key_conn(
                    conn,
                    &job_id,
                    &run_id,
                    &content,
                    DeliveryUrgency::Steer,
                    Some(&push_key),
                )
                .await?;
                conn.execute(
                    "UPDATE wake_measures SET state = 'fired', outcome = ?1, fired_at = ?2, \
                     updated_at = ?2 WHERE id = ?3",
                    params![outcome, now, id.as_str()],
                )
                .await?;
                Ok(true)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if !delivered {
        return Ok(MeasureFiring::Gone);
    }
    if let Err(error) = runtime.host.nudge(&job_id, DeliveryUrgency::Steer) {
        log::warn!(
            "Wake measure '{}' delivered but not nudged: {error}",
            measure.id
        );
    }
    Ok(MeasureFiring::Delivered)
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct MeasureValidationPass {
    pub validated: usize,
    pub failed: usize,
    pub waiting: usize,
}

pub async fn validate_pending_measures(
    runtime: &MeasurementRuntime,
    boot: &RunnerBoot,
    containment: &dyn Containment,
) -> Result<MeasureValidationPass, String> {
    settle_pending_measures(runtime, Some(boot), containment, None).await
}

#[doc(hidden)]
pub async fn settle_closed_issue(
    runtime: &MeasurementRuntime,
    issue_uri: &str,
) -> Result<(), String> {
    let containment = runtime.host.containment();
    let metrics = crate::wakes::metrics::settle_pending_metrics(
        runtime,
        None,
        &*containment,
        Some(issue_uri),
    )
    .await;
    let live = settle_closed_live_measures(runtime, issue_uri, &*containment).await;
    let measures = settle_pending_measures(runtime, None, &*containment, Some(issue_uri)).await;
    live?;
    metrics?;
    measures?;
    Ok(())
}

pub(super) async fn settle_closed_live_measures(
    runtime: &MeasurementRuntime,
    issue_uri: &str,
    containment: &dyn Containment,
) -> Result<(), String> {
    let measures = query_measures(
        &runtime.private_db,
        format!("{SELECT_MEASURE} WHERE {PENDING_LIVE} AND live_target = ?1 COLLATE NOCASE"),
        vec![issue_uri.into()],
    )
    .await?;
    if !measures.is_empty() {
        if let IssueDeployment::Closed(reason) =
            issue_deployment(runtime, issue_uri, None, containment).await?
        {
            for measure in measures {
                cancel_live_measure(runtime, &measure, &reason).await?;
            }
        }
    }
    Ok(())
}

pub(super) async fn settle_pending_measures(
    runtime: &MeasurementRuntime,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
    only_issue: Option<&str>,
) -> Result<MeasureValidationPass, String> {
    let mut pass = MeasureValidationPass::default();
    for measure in validation_pending_measures(&runtime.private_db).await? {
        let Some(issue) = measure.issue_uri.as_deref() else {
            pass.waiting += 1;
            continue;
        };
        if only_issue.is_some_and(|target| !target.eq_ignore_ascii_case(issue)) {
            continue;
        }
        match issue_deployment(runtime, issue, boot, containment).await? {
            IssueDeployment::Deployed => {}
            IssueDeployment::Closed(reason) => {
                if report_validation_failure(runtime, &measure, &reason, true).await? {
                    pass.failed += 1;
                } else {
                    pass.waiting += 1;
                }
                continue;
            }
            IssueDeployment::Undeployed { .. } | IssueDeployment::Open { .. } => {
                pass.waiting += 1;
                continue;
            }
            IssueDeployment::Unknown(why) => {
                log::info!("wake measure '{}' stays unvalidated: {why}", measure.id);
                pass.waiting += 1;
                continue;
            }
        }
        match validate_measure_sql(runtime, &measure.source, &measure.sql).await {
            Ok(()) => {
                runtime
                    .private_db
                    .execute(
                        "UPDATE wake_measures SET validation = 'validated', updated_at = ?1 \
                         WHERE id = ?2 AND validation = 'pending'",
                        params![chrono::Utc::now().timestamp(), measure.id.as_str()],
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                pass.validated += 1;
            }
            Err(error) => {
                if report_validation_failure(runtime, &measure, &error.message, false).await? {
                    pass.failed += 1;
                } else {
                    pass.waiting += 1;
                }
            }
        }
    }
    Ok(pass)
}

pub(super) enum ValidationReport {
    Settled,
    Waiting,
    RecordedClosed,
    Told(String),
}

pub(super) async fn report_validation_failure(
    runtime: &MeasurementRuntime,
    measure: &WakeMeasure,
    error: &str,
    cancelled: bool,
) -> Result<bool, String> {
    let report = if cancelled {
        MeasureFailure::ValidationCancelled
    } else {
        MeasureFailure::InvalidSql
    };
    report_measure_failure(runtime, measure, error, report).await
}

pub async fn cancel_live_measure(
    runtime: &MeasurementRuntime,
    measure: &WakeMeasure,
    reason: &str,
) -> Result<bool, String> {
    report_measure_failure(runtime, measure, reason, MeasureFailure::LiveCancelled).await
}

#[derive(Clone, Copy)]
pub(super) enum MeasureFailure {
    InvalidSql,
    ValidationCancelled,
    LiveCancelled,
}

pub(super) async fn report_measure_failure(
    runtime: &MeasurementRuntime,
    measure: &WakeMeasure,
    error: &str,
    report: MeasureFailure,
) -> Result<bool, String> {
    let cancelled = !matches!(report, MeasureFailure::InvalidSql);
    let live_cancelled = matches!(report, MeasureFailure::LiveCancelled);
    let content = if live_cancelled {
        format!(
            "Scheduled measurement `{}` ({}) was cancelled: {error}.",
            measure.id, measure.reason
        )
    } else if cancelled {
        format!(
            "Scheduled measurement `{}` was cancelled: {error}.",
            measure.id
        )
    } else {
        render_validation_failure(measure, error)
    };
    let (id, thread_id, error) = (
        measure.id.clone(),
        measure.home_id.clone(),
        error.to_string(),
    );
    let readings = runtime.readings.clone();
    let outcome = runtime
        .private_db
        .write(move |conn| {
            let (id, thread_id, error, content) = (
                id.clone(),
                thread_id.clone(),
                error.clone(),
                content.clone(),
            );
            let readings = readings.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM wake_measures WHERE id = ?1 AND state = 'pending'
                         AND CASE WHEN ?2 THEN live_target IS NOT NULL AND live_at IS NULL
                                  ELSE validation = 'pending' END",
                        params![id.as_str(), i64::from(live_cancelled)],
                    )
                    .await?;
                let eligible = rows.next().await?.is_some();
                drop(rows);
                if !eligible {
                    return Ok(ValidationReport::Settled);
                }
                let recipient = thread_recipient_conn(&*readings, conn, &thread_id).await?;
                if !cancelled && matches!(recipient, Recipient::Waiting) {
                    return Ok(ValidationReport::Waiting);
                }
                conn.execute(
                    "UPDATE wake_measures SET
                     validation = CASE WHEN ?5 THEN validation ELSE 'failed' END,
                     validation_error = CASE WHEN ?5 THEN validation_error ELSE ?1 END,
                     live_cancel_reason = CASE WHEN ?5 THEN ?1 ELSE live_cancel_reason END,
                     updated_at = ?2, state = CASE WHEN ?4 THEN 'fired' ELSE state END,
                     outcome = CASE WHEN ?4 THEN 'closed' ELSE outcome END,
                     fired_at = CASE WHEN ?4 THEN ?2 ELSE fired_at END WHERE id = ?3",
                    params![
                        error.as_str(),
                        chrono::Utc::now().timestamp(),
                        id.as_str(),
                        i64::from(cancelled),
                        i64::from(live_cancelled)
                    ],
                )
                .await?;
                if cancelled && matches!(recipient, Recipient::Waiting) {
                    let job = readings.ensure_thread_session(conn, &thread_id).await?;
                    readings
                        .insert_system_push_once(
                            conn,
                            &job,
                            None,
                            &content,
                            DeliveryUrgency::Steer,
                            &format!("measure-validation:{id}"),
                        )
                        .await?;
                    return Ok(ValidationReport::Settled);
                }
                let Recipient::Run { job_id, run_id } = recipient else {
                    return Ok(ValidationReport::RecordedClosed);
                };
                crate::direct::insert_system_direct_push_with_key_conn(
                    conn,
                    &job_id,
                    &run_id,
                    &content,
                    DeliveryUrgency::Steer,
                    Some(&format!("measure-validation:{id}")),
                )
                .await?;
                Ok(ValidationReport::Told(job_id))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match outcome {
        ValidationReport::Settled | ValidationReport::RecordedClosed => Ok(true),
        ValidationReport::Waiting => Ok(false),
        ValidationReport::Told(job_id) => {
            if let Err(error) = runtime.host.nudge(&job_id, DeliveryUrgency::Steer) {
                log::warn!(
                    "Wake measure '{}' validation failure delivered but not nudged: {error}",
                    measure.id
                );
            }
            Ok(true)
        }
    }
}

pub(super) fn render_validation_failure(measure: &WakeMeasure, error: &str) -> String {
    let issue = measure
        .issue_uri
        .as_deref()
        .map(issue_label)
        .unwrap_or_else(|| "its issue".to_string());
    let timing = match (&measure.live_target, measure.live_at) {
        (Some(target), None) => {
            let soak = measure.live_delay_secs.unwrap_or_default();
            format!("It is still waiting for a live build containing {target}, with a {soak}s soak before it runs.")
        }
        _ => {
            let due = cairn_platform::clock::stamp(measure.due_at)
                .unwrap_or_else(|| measure.due_at.to_string());
            format!("It stays scheduled for {due} and would deliver this error then.")
        }
    };
    format!(
        "Scheduled measurement `{id}` ({reason}) was accepted before {issue} was deployed, and the running build contains {issue} now, but its query still does not prepare:\n```\n{error}\n```\n\nQuery on {source}:\n```sql\n{sql}\n```\n\n{timing} Re-file it corrected and cancel this one with delete {{unsubscribe:{{kind:\"measure\",ref:\"{id}\"}}}}.",
        id = measure.id,
        reason = measure.reason,
        source = measure.source,
        sql = measure.sql,
    )
}

pub async fn validate_pending_measures_at_boot(runtime: &MeasurementRuntime) {
    let Some(boot) = current_boot() else {
        return;
    };
    if boot.source_commit.is_none() {
        return;
    }
    match validate_pending_measures(runtime, boot, &*runtime.host.containment()).await {
        Ok(pass) if pass == MeasureValidationPass::default() => {}
        Ok(pass) => log::info!(
            "pending wake measures this boot: {} validated, {} failed, {} waiting",
            pass.validated,
            pass.failed,
            pass.waiting
        ),
        Err(error) => log::warn!("pending wake measures were not validated this boot: {error}"),
    }
}

pub(super) async fn comment_on_issue(
    runtime: &MeasurementRuntime,
    request: &CallbackRequest,
    issue: &str,
    content: &str,
) -> Result<(), String> {
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(issue) else {
        return Err(format!("{issue} is not an issue URI"));
    };
    runtime
        .host
        .comment_on_issue(request, &project, number, content)
        .await
}
