use super::*;
use crate::wakes::measurement_host::{MeasurementRuntime, ReadingHost};
use cairn_db::storage::metrics::{self as store, Recorded};
use cairn_db::storage::{DbError, DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;
use cairn_domain::DeliveryUrgency;

pub(super) async fn project_key_conn(
    conn: &TrackedConnection,
    project_id: &str,
) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT key FROM projects WHERE id = ?1",
            params![project_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.text(0),
        None => Err(DbError::Internal(format!("project {project_id} not found"))),
    }
}

pub(super) async fn thread_status_conn(
    conn: &TrackedConnection,
    thread_id: &str,
) -> DbResult<Option<(String, String)>> {
    let mut rows = conn
        .query(
            "SELECT name, status FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok((row.text(0)?, row.text(1)?)))
        .transpose()
}

pub(super) enum OwnerRun {
    Run(String),
    Waiting,
    Unavailable,
}

pub(super) async fn latest_run_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
            params![job_id],
        )
        .await?;
    rows.next().await?.map(|row| row.text(0)).transpose()
}

pub(super) async fn owner_run_conn(
    conn: &TrackedConnection,
    metric: &Metric,
) -> DbResult<OwnerRun> {
    let Some(owner) = metric.owner_thread_id.as_deref() else {
        return Ok(OwnerRun::Unavailable);
    };
    match thread_status_conn(conn, owner).await? {
        Some((_, status)) if status == "active" => {}
        _ => return Ok(OwnerRun::Unavailable),
    }
    let Some(job) = cairn_db::lineage::live_session_job_id_conn(conn, owner).await? else {
        return Ok(OwnerRun::Waiting);
    };
    Ok(match latest_run_conn(conn, &job).await? {
        Some(run) => OwnerRun::Run(run),
        None => OwnerRun::Waiting,
    })
}

pub(super) async fn refresh_owner_conn(
    conn: &TrackedConnection,
    metric: &mut Metric,
    now: i64,
) -> DbResult<bool> {
    if metric.status != MetricStatus::Active {
        return Ok(false);
    }
    let available = match metric.owner_thread_id.as_deref() {
        None => false,
        Some(owner) => {
            matches!(thread_status_conn(conn, owner).await?, Some((_, status)) if status == "active")
        }
    };
    if available {
        return Ok(false);
    }
    store::mark_owner_unavailable_conn(conn, metric, now).await?;
    metric.status = MetricStatus::OwnerUnavailable;
    metric.unavailable_since_ms = Some(now);
    metric.current_attempt_id = None;
    Ok(true)
}

pub(super) async fn deliver_conn(
    readings: &dyn ReadingHost,
    conn: &TrackedConnection,
    recorded: &Recorded,
) -> DbResult<Vec<(String, DeliveryUrgency)>> {
    let (Some(transition), Some(rule), Some(value)) = (
        recorded.transition,
        recorded.metric.alert.as_ref(),
        recorded.reading.value,
    ) else {
        return Ok(Vec::new());
    };
    let metric = &recorded.metric;
    let project_key = project_key_conn(conn, &metric.project_id).await?;
    let content = alert_message(
        metric,
        rule,
        value,
        transition,
        &metric_uri(&project_key, &metric.name),
    );
    let recipients: Vec<String> = match &rule.recipients {
        Some(ids) => ids.clone(),
        None => metric.owner_thread_id.iter().cloned().collect(),
    };
    let mut nudges = Vec::new();
    for thread_id in recipients {
        nudges.extend(
            deliver_to_thread_conn(
                readings,
                conn,
                &thread_id,
                &content,
                transition == Transition::Onset,
                &alert_key(metric.id, recorded.reading.id, transition, &thread_id),
            )
            .await?,
        );
    }
    Ok(nudges)
}

pub async fn deliver_to_thread_conn(
    readings: &dyn ReadingHost,
    conn: &TrackedConnection,
    thread_id: &str,
    content: &str,
    wake: bool,
    key: &str,
) -> DbResult<Option<(String, DeliveryUrgency)>> {
    let Some((_, status)) = thread_status_conn(conn, thread_id).await? else {
        return Ok(None);
    };
    let active = status == "active";
    let job = if active {
        readings.ensure_thread_session(conn, thread_id).await?
    } else {
        match cairn_db::lineage::live_session_job_id_conn(conn, thread_id).await? {
            Some(job) => job,
            None => return Ok(None),
        }
    };
    let run = latest_run_conn(conn, &job).await?;
    let urgency = if wake && active {
        DeliveryUrgency::Steer
    } else {
        DeliveryUrgency::Passive
    };
    let inserted = readings
        .insert_system_push_once(conn, &job, run.as_deref(), content, urgency, key)
        .await?;
    Ok(
        (inserted && run.is_some() && urgency != DeliveryUrgency::Passive)
            .then_some((job, urgency)),
    )
}

#[doc(hidden)]
pub fn nudge_all(runtime: &MeasurementRuntime, nudges: Vec<(String, DeliveryUrgency)>) {
    for (job, urgency) in nudges {
        if let Err(error) = runtime.host.nudge(&job, urgency) {
            log::warn!("message committed for {job} but not nudged: {error}");
        }
    }
}

pub(super) fn announce(runtime: &MeasurementRuntime, project_id: &str) {
    for table in ["metrics", "metric_readings"] {
        runtime.host.emit_db_change(
            serde_json::json!({"table": table, "action": "update", "projectId": project_id}),
        );
    }
}

pub(super) async fn tell_owner_conn(
    readings: &dyn ReadingHost,
    conn: &TrackedConnection,
    metric: &Metric,
    content: &str,
    key: &str,
) -> DbResult<Vec<(String, DeliveryUrgency)>> {
    let Some(owner) = metric.owner_thread_id.as_deref() else {
        return Ok(Vec::new());
    };
    if !matches!(thread_status_conn(conn, owner).await?, Some((_, status)) if status == "active") {
        return Ok(Vec::new());
    }
    let job = readings.ensure_thread_session(conn, owner).await?;
    let run = latest_run_conn(conn, &job).await?;
    let inserted = readings
        .insert_system_push_once(
            conn,
            &job,
            run.as_deref(),
            content,
            DeliveryUrgency::Steer,
            key,
        )
        .await?;
    Ok(if inserted && run.is_some() {
        vec![(job, DeliveryUrgency::Steer)]
    } else {
        Vec::new()
    })
}

pub(super) async fn reload_conn(conn: &TrackedConnection, id: i64) -> DbResult<Metric> {
    store::metric_by_id_conn(conn, id)
        .await?
        .ok_or_else(|| DbError::Internal(format!("metric {id} vanished")))
}
