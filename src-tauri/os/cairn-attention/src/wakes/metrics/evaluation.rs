use super::*;
use crate::wakes::measurement_host::MeasurementRuntime;
use crate::wakes::measures::{self, APP_DB_SOURCE};
use crate::wakes::rebuild::{current_boot, Containment, RunnerBoot};
use cairn_common::protocol::CallbackRequest;
use cairn_db::storage::metrics::{self as store, Recorded};
use cairn_db::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;
use std::sync::Arc;

pub(super) const EVALUATION_CEILING: std::time::Duration = std::time::Duration::from_secs(75);

pub async fn read_metric_sql(
    runtime: &MeasurementRuntime,
    request: &CallbackRequest,
    sql: &str,
) -> Result<(f64, Option<i64>), String> {
    let rows = runtime.host.read_metric_rows(request, sql).await?;
    reading_from_rows(&rows)
}

#[derive(Debug, Clone)]
pub struct Started {
    pub metric: Metric,
    pub attempt: i64,
    pub run_id: String,
}

#[derive(Debug, Default)]
pub struct Admission {
    pub started: Vec<Started>,
    pub blocked_until_ms: Option<i64>,
}

pub async fn admit(db: &LocalDb, now: i64) -> Result<Admission, String> {
    db.exclusive(move |conn| {
        Box::pin(async move {
            store::expire_stale_attempts_conn(conn, now).await?;
            let mut admission = Admission::default();
            let budget = store::start_budget_conn(conn, now).await?;
            let mut room = budget.room();
            for _ in 0..ADMISSION_PAGES {
                let deferred = admit_page(conn, now, &budget, &mut room, &mut admission).await?;
                if room == 0 || deferred == 0 {
                    break;
                }
            }
            Ok(admission)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) const ADMISSION_PAGES: usize = 4;

pub(super) async fn admit_page(
    conn: &TrackedConnection,
    now: i64,
    budget: &store::StartBudget,
    room: &mut i64,
    admission: &mut Admission,
) -> DbResult<usize> {
    let mut moved = 0;
    {
        let due = store::due_metrics_conn(conn, now).await?;
        for mut metric in due {
            if metric.current_attempt_id.is_some() {
                continue;
            }
            if *room == 0 {
                admission.blocked_until_ms =
                    Some(budget.frees_at_ms.unwrap_or(now + store::BUDGET_WINDOW_MS));
                break;
            }
            let run = match owner_run_conn(conn, &metric).await? {
                OwnerRun::Run(run) => run,
                OwnerRun::Waiting => {
                    store::defer_conn(conn, metric.id, now + store::OWNER_WAIT_MS).await?;
                    moved += 1;
                    continue;
                }
                OwnerRun::Unavailable => {
                    refresh_owner_conn(conn, &mut metric, now).await?;
                    moved += 1;
                    continue;
                }
            };
            let owner = metric.owner_thread_id.clone().unwrap_or_default();
            let held = store::owner_running_conn(conn, &metric.project_id, &owner).await?;
            if held >= store::MAX_IN_FLIGHT_PER_OWNER {
                let free_at = store::owner_free_at_conn(conn, &metric.project_id, &owner)
                    .await?
                    .unwrap_or(now + store::ATTEMPT_LEASE_MS)
                    .max(now + 1);
                store::defer_conn(conn, metric.id, free_at).await?;
                moved += 1;
                continue;
            }
            let attempt = store::begin_attempt_conn(conn, &metric, now).await?;
            *room -= 1;
            admission.started.push(Started {
                metric,
                attempt,
                run_id: run,
            });
        }
    }
    Ok(moved)
}

pub async fn record_attempt(
    runtime: &MeasurementRuntime,
    db: &LocalDb,
    attempt: i64,
    outcome: Result<(f64, Option<i64>), String>,
    now: i64,
) -> Result<Option<Recorded>, String> {
    let readings = runtime.readings.clone();
    let written = db
        .write(move |conn| {
            let (outcome, readings) = (outcome.clone(), readings.clone());
            Box::pin(async move {
                let metric_id = {
                    let mut rows = conn
                        .query(
                            "SELECT metric_id FROM metric_readings WHERE id = ?1",
                            params![attempt],
                        )
                        .await?;
                    rows.next().await?.map(|row| row.i64(0)).transpose()?
                };
                let Some(metric_id) = metric_id else {
                    return Ok(None);
                };
                let mut metric = reload_conn(conn, metric_id).await?;
                refresh_owner_conn(conn, &mut metric, now).await?;
                let Some(recorded) =
                    store::finish_attempt_conn(conn, attempt, &outcome, now).await?
                else {
                    return Ok(None);
                };
                if let Some(owner) = recorded.metric.owner_thread_id.as_deref() {
                    store::release_owner_deferrals_conn(
                        conn,
                        &recorded.metric.project_id,
                        owner,
                        now,
                    )
                    .await?;
                }
                let mut nudges = deliver_conn(&*readings, conn, &recorded).await?;
                nudges.extend(
                    readings
                        .reading_recorded(conn, &recorded.metric, &recorded.reading, now)
                        .await?,
                );
                Ok(Some((recorded, nudges)))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((recorded, nudges)) = written else {
        return Ok(None);
    };
    nudge_all(runtime, nudges);
    announce(runtime, &recorded.metric.project_id);
    Ok(Some(recorded))
}

pub async fn evaluate(runtime: MeasurementRuntime, db: Arc<LocalDb>, started: Started) {
    let request = measures::thread_read_request(&started.run_id);
    let sql = started.metric.sql.clone().unwrap_or_default();
    let outcome = match tokio::time::timeout(
        EVALUATION_CEILING,
        read_metric_sql(&runtime, &request, &sql),
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(_) => Err(format!(
            "the query did not return within {}s",
            EVALUATION_CEILING.as_secs()
        )),
    };
    if let Err(error) = record_attempt(&runtime, &db, started.attempt, outcome, now_ms()).await {
        log::error!(
            "metric {} attempt {} was read but not recorded: {error}",
            started.metric.name,
            started.attempt
        );
    }
    wake_scheduler();
}

pub async fn next_metric_wake(runtime: &MeasurementRuntime, now: i64) -> Option<i64> {
    let mut soonest: Option<i64> = None;
    for db in runtime.host.all_databases().await {
        match db.query_opt_i64(store::NEXT_DUE, ()).await {
            Ok(Some(due)) => soonest = Some(soonest.map_or(due, |at| at.min(due))),
            Ok(None) => {}
            Err(error) => log::error!("Failed to load the next metric due: {error}"),
        }
    }
    let blocked = BLOCKED_UNTIL_MS.load(Ordering::Acquire);
    soonest.map(|due| {
        if due <= now && blocked > now {
            blocked
        } else {
            due
        }
    })
}

pub async fn fire_due_metrics(runtime: &MeasurementRuntime, now: i64) -> bool {
    let mut blocked = 0;
    let mut admitted = Vec::new();
    let mut ok = true;
    for db in runtime.host.all_databases().await {
        match admit(&db, now).await {
            Ok(admission) => {
                if let Some(until) = admission.blocked_until_ms {
                    blocked = blocked.max(until);
                }
                admitted.extend(
                    admission
                        .started
                        .into_iter()
                        .map(|started| (db.clone(), started)),
                );
            }
            Err(error) => {
                log::error!("Failed to admit due metrics: {error}");
                ok = false;
            }
        }
    }
    BLOCKED_UNTIL_MS.store(blocked, Ordering::Release);
    for (db, started) in admitted {
        cairn_common::task::spawn(evaluate(runtime.clone(), db, started));
    }
    ok
}

pub async fn validate_pending_metrics(
    runtime: &MeasurementRuntime,
    boot: &RunnerBoot,
    containment: &dyn Containment,
) -> Result<usize, String> {
    settle_pending_metrics(runtime, Some(boot), containment, None).await
}

pub async fn settle_pending_metrics(
    runtime: &MeasurementRuntime,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
    only_issue: Option<&str>,
) -> Result<usize, String> {
    let mut settled = 0;
    for db in runtime.host.all_databases().await {
        let pending = db
            .read(|conn| Box::pin(async move { store::validation_pending_conn(conn).await }))
            .await
            .map_err(|error| error.to_string())?;
        for metric in pending {
            let Some(issue) = metric.validation_issue_uri.as_deref() else {
                continue;
            };
            if only_issue.is_some_and(|target| !target.eq_ignore_ascii_case(issue)) {
                continue;
            }
            let (error, closed) =
                match measures::issue_deployment(runtime, issue, boot, containment).await? {
                    measures::IssueDeployment::Deployed => {
                        (validation_error(runtime, &db, &metric).await, false)
                    }
                    measures::IssueDeployment::Closed(reason) => (Some(reason), true),
                    _ => continue,
                };
            let (id, generation, now) = (metric.id, metric.generation, now_ms());
            let readings = runtime.readings.clone();
            let nudges = db
                .write(move |conn| {
                    let (error, readings) = (error.clone(), readings.clone());
                    Box::pin(async move {
                        let Some(metric) = store::settle_validation_conn(
                            conn,
                            id,
                            generation,
                            error.as_deref(),
                            now,
                        )
                        .await?
                        else {
                            return Ok(Vec::new());
                        };
                        let Some(error) = error else {
                            return Ok(Vec::new());
                        };
                        let content = if closed {
                            cairn_db::storage::criteria::withdraw_for_metric_conn(
                                conn, &metric.project_id, &metric.name, &error, now,
                            ).await?;
                            format!("Metric `{}` will not be read: {error}. Its unanswered criteria were withdrawn.", metric.name)
                        } else {
                            validation_failure(&metric, &error)
                        };
                        tell_owner_conn(
                            &*readings,
                            conn,
                            &metric,
                            &content,
                            &format!("metric-validation:{id}:{generation}"),
                        )
                        .await
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            nudge_all(runtime, nudges);
            announce(runtime, &metric.project_id);
            settled += 1;
        }
    }
    if settled > 0 {
        wake_scheduler();
    }
    Ok(settled)
}

pub(super) async fn validation_error(
    runtime: &MeasurementRuntime,
    db: &LocalDb,
    metric: &Metric,
) -> Option<String> {
    let sql = metric.sql.clone().unwrap_or_default();
    if let Err(error) = measures::validate_measure_sql(runtime, APP_DB_SOURCE, &sql).await {
        return Some(error.message);
    }
    let owner = metric.clone();
    let run = match db
        .read(move |conn| {
            let owner = owner.clone();
            Box::pin(async move { owner_run_conn(conn, &owner).await })
        })
        .await
    {
        Ok(OwnerRun::Run(run)) => run,
        Ok(OwnerRun::Waiting | OwnerRun::Unavailable) => return None,
        Err(error) => {
            log::warn!(
                "metric {}: its owner's run could not be read for a trial read ({error}); validated on preparing alone",
                metric.name
            );
            return None;
        }
    };
    let request = measures::thread_read_request(&run);
    match tokio::time::timeout(EVALUATION_CEILING, read_metric_sql(runtime, &request, &sql)).await {
        Ok(Ok(_)) => None,
        Ok(Err(error)) => Some(format!("a trial read failed: {error}")),
        Err(_) => Some(format!(
            "a trial read did not return within {}s",
            EVALUATION_CEILING.as_secs()
        )),
    }
}

pub(super) fn validation_failure(metric: &Metric, error: &str) -> String {
    format!(
        "Metric `{}` was accepted before {} was deployed, and the running build contains it now, but its query still fails there:\n```\n{error}\n```\nIt is not read until it is patched with corrected sql.",
        metric.name,
        metric.validation_issue_uri.as_deref().unwrap_or("its issue"),
    )
}

pub async fn validate_pending_metrics_at_boot(runtime: &MeasurementRuntime) {
    let Some(boot) = current_boot() else {
        return;
    };
    if boot.source_commit.is_none() {
        return;
    }
    match validate_pending_metrics(runtime, boot, &*runtime.host.containment()).await {
        Ok(0) => {}
        Ok(settled) => log::info!("pending metric validations settled this boot: {settled}"),
        Err(error) => log::warn!("pending metrics were not validated this boot: {error}"),
    }
}
