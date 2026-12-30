use super::*;
use crate::wakes::measurement_host::MeasurementRuntime;
use cairn_db::storage::metrics::{self as store, Reading};
use cairn_db::storage::{DbResult, LocalDb, TrackedConnection};

#[derive(Debug, Clone)]
pub struct MetricView {
    pub metric: Metric,
    pub owner_name: String,
    pub latest_ok: Option<Reading>,
    pub latest: Option<Reading>,
    pub owner_uri: Option<String>,
    pub trend: Vec<Reading>,
}

pub(super) async fn view_conn(conn: &TrackedConnection, metric: Metric) -> DbResult<MetricView> {
    let owner_home = match metric.owner_thread_id.as_deref() {
        Some(owner) => cairn_db::lineage::home_for_thread_conn(conn, owner).await?,
        None => None,
    };
    let owner_name = owner_home
        .as_ref()
        .map(|(_, home)| home.own_name().to_owned())
        .unwrap_or_else(|| metric.owner_name.clone());
    let owner_uri = owner_home.map(|(key, home)| cairn_uri::build_thread_uri(&key, &home));
    Ok(MetricView {
        latest_ok: store::latest_conn(conn, metric.id, true).await?,
        latest: store::latest_conn(conn, metric.id, false).await?,
        owner_name,
        owner_uri,
        trend: Vec::new(),
        metric,
    })
}

pub(super) async fn refresh_owners(db: &LocalDb, metrics: &mut [Metric]) -> Result<(), String> {
    let ids: Vec<i64> = metrics
        .iter()
        .filter(|metric| metric.status == MetricStatus::Active)
        .map(|metric| metric.id)
        .collect();
    if ids.is_empty() {
        return Ok(());
    }
    let now = now_ms();
    let changed = db
        .write(move |conn| {
            let ids = ids.clone();
            Box::pin(async move {
                let mut changed = Vec::new();
                for id in ids {
                    if let Some(mut metric) = store::metric_by_id_conn(conn, id).await? {
                        if refresh_owner_conn(conn, &mut metric, now).await? {
                            changed.push(metric);
                        }
                    }
                }
                Ok(changed)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    for updated in changed {
        if let Some(slot) = metrics.iter_mut().find(|metric| metric.id == updated.id) {
            *slot = updated;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct ListFilter {
    pub owner: Option<String>,
    pub alerting: bool,
    pub after: Option<String>,
    pub limit: i64,
    pub trend: bool,
}

pub async fn list_metrics(
    runtime: &MeasurementRuntime,
    project_key: &str,
    filter: &ListFilter,
) -> Result<(Vec<MetricView>, bool), String> {
    let (db, project_id) = project_id(runtime, project_key).await?;
    let owner = match filter.owner.as_deref() {
        Some(uri) => Some(
            resolve_thread(runtime, &db, &project_id, project_key, uri)
                .await?
                .0,
        ),
        None => None,
    };
    let (after, limit, alerting) = (filter.after.clone(), filter.limit, filter.alerting);
    let mut metrics = Vec::new();
    let mut cursor = after;
    let mut more = false;
    loop {
        let (project_id, owner, page_after) = (project_id.clone(), owner.clone(), cursor.clone());
        let mut page = db
            .read(move |conn| {
                let (project_id, owner, page_after) =
                    (project_id.clone(), owner.clone(), page_after.clone());
                Box::pin(async move {
                    store::list_conn(
                        conn,
                        &project_id,
                        owner.as_deref(),
                        page_after.as_deref(),
                        limit + 1,
                    )
                    .await
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        let exhausted = page.len() as i64 <= limit;
        cursor = page.last().map(|metric| metric.name.clone());
        if alerting {
            refresh_owners(&db, &mut page).await?;
        }
        for metric in page {
            if alerting && (metric.status != MetricStatus::Active || !metric.alert_state.alerting) {
                continue;
            }
            if metrics.len() as i64 == limit {
                more = true;
                break;
            }
            metrics.push(metric);
        }
        if more || exhausted || !alerting {
            if !alerting && !exhausted {
                more = true;
            }
            break;
        }
    }
    if !alerting {
        refresh_owners(&db, &mut metrics).await?;
    }
    let trend = filter.trend;
    let views = db
        .read(move |conn| {
            let metrics = metrics.clone();
            Box::pin(async move {
                let mut recent = std::collections::HashMap::<i64, Vec<Reading>>::new();
                if trend {
                    let ids: Vec<_> = metrics.iter().map(|metric| metric.id).collect();
                    for reading in store::recent_for_metrics_conn(conn, &ids).await? {
                        recent.entry(reading.metric_id).or_default().push(reading);
                    }
                }
                let mut views = Vec::with_capacity(metrics.len());
                for metric in metrics {
                    let mut view = view_conn(conn, metric).await?;
                    view.trend = recent.remove(&view.metric.id).unwrap_or_default();
                    views.push(view);
                }
                Ok(views)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok((views, more))
}

pub struct DetailPage {
    pub readings: store::HistoryPage,
    pub alerts: Option<store::HistoryPage>,
    pub predictions: Option<store::HistoryPage>,
}

pub struct MetricDetail {
    pub view: MetricView,
    pub readings: Vec<Reading>,
    pub alerts: Option<Vec<store::AlertEvent>>,
    pub predictions: Option<Vec<cairn_db::storage::criteria::MetricCriterion>>,
}

pub async fn metric_detail(
    runtime: &MeasurementRuntime,
    project_key: &str,
    name: &str,
    page: DetailPage,
) -> Result<MetricDetail, String> {
    let (db, project_id) = project_id(runtime, project_key).await?;
    let uri = metric_uri(project_key, name);
    let metric = load_named(&db, &project_id, name)
        .await
        .map_err(|why| format!("{uri}: {why}"))?;
    let mut metrics = vec![metric];
    refresh_owners(&db, &mut metrics).await?;
    let metric = metrics.remove(0);
    db.read(move |conn| {
        let metric = metric.clone();
        let readings = page.readings.clone();
        let alerts = page.alerts.clone();
        let predictions = page.predictions.clone();
        Box::pin(async move {
            let readings = store::history_conn(conn, metric.id, &readings).await?;
            let alerts = match alerts {
                Some(page) => Some(store::alert_history_conn(conn, metric.id, &page).await?),
                None => None,
            };
            let predictions = match predictions {
                Some(page) => Some(
                    cairn_db::storage::criteria::metric_criteria_conn(
                        conn,
                        &metric.project_id,
                        &metric.name,
                        page.before,
                        page.limit,
                    )
                    .await?,
                ),
                None => None,
            };
            Ok(MetricDetail {
                view: view_conn(conn, metric).await?,
                readings,
                alerts,
                predictions,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}
