use super::*;
use crate::wakes::measurement_host::{MeasurementRuntime, ReadingHost};
use crate::wakes::measures::{self, DeferredValidation, APP_DB_SOURCE};
use crate::wakes::rebuild::current_boot;
use cairn_common::protocol::CallbackRequest;
use cairn_db::storage::metrics::{self as store, MetricChange, NewMetric, Push, Reading, Recorded};
use cairn_db::storage::LocalDb;
use cairn_domain::DeliveryUrgency;
use std::sync::Arc;

pub(super) async fn project_id(
    runtime: &MeasurementRuntime,
    project_key: &str,
) -> Result<(Arc<LocalDb>, String), String> {
    let db = runtime.host.database_for_project(project_key).await;
    let id = runtime.host.project_id(&db, project_key).await?;
    Ok((db, id))
}

pub(super) fn owner_refusal(metric: &Metric, uri: &str) -> String {
    format!(
        "{uri} belongs to {}; only its owner or the operator may change it, retire it or push to it",
        metric.owner_name
    )
}

pub(super) async fn resolve_thread(
    runtime: &MeasurementRuntime,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    uri: &str,
) -> Result<(String, String, bool), String> {
    let home = match cairn_uri::parse_uri(uri.trim())
        .as_ref()
        .and_then(cairn_uri::thread_root)
    {
        Some((project, home)) => {
            if cairn_uri::canonical_project(&project) != cairn_uri::canonical_project(project_key) {
                return Err(format!(
                    "{uri} is a thread of another project; a metric's owner and recipients are threads of {project_key}"
                ));
            }
            home
        }
        _ => {
            return Err(format!(
                "`{uri}` is not a thread address; write cairn://p/{project_key}/t/<thread>"
            ))
        }
    };
    let id = runtime
        .host
        .thread_id(db, project_id, &home)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{uri} names no thread"))?;
    let status = db
        .query_opt_text("SELECT status FROM threads WHERE id = ?1", (id.clone(),))
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{uri} names no thread"))?;
    Ok((id, home.path(), status == "active"))
}

pub(super) async fn resolve_recipients(
    runtime: &MeasurementRuntime,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    uris: Option<&[String]>,
) -> Result<Option<Vec<String>>, String> {
    let Some(uris) = uris else {
        return Ok(None);
    };
    let mut ids = Vec::new();
    for uri in uris {
        let (id, _, _) = resolve_thread(runtime, db, project_id, project_key, uri).await?;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    Ok(Some(ids))
}

pub(super) async fn alert_rule(
    runtime: &MeasurementRuntime,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    spec: Option<&AlertSpec>,
) -> Result<Option<AlertRule>, String> {
    let Some(spec) = spec else {
        return Ok(None);
    };
    Ok(Some(AlertRule {
        op: spec.comparison,
        threshold: spec.threshold,
        consecutive: spec.consecutive,
        recipients: resolve_recipients(
            runtime,
            db,
            project_id,
            project_key,
            spec.recipients.as_deref(),
        )
        .await?,
    }))
}

pub(super) async fn validate_sql(
    runtime: &MeasurementRuntime,
    request: &CallbackRequest,
    sql: &str,
    issue: Option<&str>,
) -> Result<(Validation, Option<String>, Option<DeferredValidation>), String> {
    let issue = match issue {
        Some(issue) => Some(measures::validate_measure_issue(runtime, issue).await?),
        None => None,
    };
    let deferred = measures::validate_measure_filing(
        runtime,
        APP_DB_SOURCE,
        sql,
        issue.as_deref(),
        current_boot(),
        &*runtime.host.containment(),
        &*runtime.host.merge_patches(),
    )
    .await
    .map_err(|error| error.replacen("payload.measure.sql", "sql", 1))?;
    if deferred.is_some() {
        return Ok((Validation::Pending, issue, deferred));
    }
    read_metric_sql(runtime, request, sql)
        .await
        .map_err(|error| format!("sql is refused: a trial read failed: {error}"))?;
    Ok((Validation::Validated, issue, None))
}

pub async fn define_metric(
    runtime: &MeasurementRuntime,
    request: &CallbackRequest,
    project_key: &str,
    actor: &Actor,
    definition: Definition,
    dry_run: bool,
) -> Result<String, String> {
    let (db, project_id) = project_id(runtime, project_key).await?;
    let (owner_id, owner_name) = match (actor, definition.owner.as_deref()) {
        (Actor::Thread { .. }, Some(_)) => {
            return Err(
                "owner is the operator's to give: a metric a thread defines is owned by that thread (transfer it afterwards with patch {owner})"
                    .to_string(),
            )
        }
        (Actor::Thread { id, name }, None) => (id.clone(), name.clone()),
        (Actor::Operator, Some(uri)) => {
            let (id, name, active) = resolve_thread(runtime, &db, &project_id, project_key, uri).await?;
            if !active {
                return Err(format!("{uri} is closed; a metric's owner is an active thread"));
            }
            (id, name)
        }
        (Actor::Operator, None) => {
            return Err(
                "name the owning thread: owner:\"cairn://p/<project>/t/<thread>\"".to_string(),
            )
        }
    };
    let alert = alert_rule(
        runtime,
        &db,
        &project_id,
        project_key,
        definition.alert.as_ref(),
    )
    .await?;
    let (source, sql, cadence, validation, issue, deferred) = match definition.source {
        SourceSpec::Sql {
            sql,
            cadence_seconds,
            issue,
        } => {
            let (validation, issue, deferred) =
                validate_sql(runtime, request, &sql, issue.as_deref()).await?;
            (
                SourceKind::Sql,
                Some(sql.trim().to_string()),
                Some(cadence_seconds),
                validation,
                issue,
                deferred,
            )
        }
        SourceSpec::Push => (
            SourceKind::Push,
            None,
            None,
            Validation::Validated,
            None,
            None,
        ),
    };
    let uri = metric_uri(project_key, &definition.name);
    let pending = deferred
        .map(|deferred| format!(" {} {PENDING_READS}", deferred.describe()))
        .unwrap_or_default();
    let new = NewMetric {
        project_id: project_id.clone(),
        name: definition.name,
        owner_thread_id: owner_id,
        owner_name: owner_name.clone(),
        source,
        sql,
        cadence_seconds: cadence,
        unit: definition.unit,
        description: definition.description,
        validation_issue_uri: issue,
        validation,
        alert,
        created_by: match actor {
            Actor::Operator => "user".to_string(),
            Actor::Thread { .. } => "agent".to_string(),
        },
    };
    let how = schedule_phrase(source, cadence, validation);
    if dry_run {
        return Ok(format!(
            "Would define {uri}, owned by {owner_name}, {how}.{pending}"
        ));
    }
    let now = now_ms();
    db.exclusive(move |conn| {
        let new = new.clone();
        Box::pin(async move { store::insert_metric_conn(conn, &new, now).await })
    })
    .await
    .map_err(|error| error.to_string())??;
    wake_scheduler();
    announce(runtime, &project_id);
    Ok(format!(
        "Defined {uri}, owned by {owner_name}, {how}.{pending}"
    ))
}

pub(super) async fn load_named(
    db: &LocalDb,
    project_id: &str,
    name: &str,
) -> Result<Metric, String> {
    let (project_id, name) = (project_id.to_string(), name.to_string());
    db.read(move |conn| {
        let (project_id, name) = (project_id.clone(), name.clone());
        Box::pin(async move { store::metric_by_name_conn(conn, &project_id, &name).await })
    })
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "no metric has that name in this project".to_string())
}

pub async fn patch_metric(
    runtime: &MeasurementRuntime,
    request: &CallbackRequest,
    project_key: &str,
    name: &str,
    actor: &Actor,
    patch: ItemPatch,
    dry_run: bool,
) -> Result<String, String> {
    let (db, project_id) = project_id(runtime, project_key).await?;
    let uri = metric_uri(project_key, name);
    let metric = load_named(&db, &project_id, name)
        .await
        .map_err(|why| format!("{uri}: {why}"))?;
    if !actor.may_change(&metric) {
        return Err(owner_refusal(&metric, &uri));
    }
    let patch = match patch {
        ItemPatch::Retire => {
            if dry_run {
                return Ok(format!("Would retire {uri}, keeping its readings"));
            }
            let retired = commit_retire(&db, metric.id, actor, now_ms())
                .await?
                .map_err(|why| format!("{uri}: {why}"))?;
            announce(runtime, &project_id);
            return Ok(if retired {
                format!("Retired {uri}: it is no longer read or pushed to and its alert is off; its readings are kept")
            } else {
                format!("{uri} was already retired")
            });
        }
        ItemPatch::Change(patch) => patch,
    };
    if metric.status == MetricStatus::Retired {
        return Err(format!("{uri} is retired; define a new metric instead"));
    }
    if metric.source == SourceKind::Push
        && (patch.sql.is_some() || patch.cadence_seconds.is_some() || patch.issue.is_some())
    {
        return Err(format!(
            "{uri} is told by push; sql, every and issue belong to an SQL metric (its source cannot change: define a new metric)"
        ));
    }
    let mut change = MetricChange {
        cadence_seconds: patch.cadence_seconds,
        unit: patch.unit,
        description: patch.description,
        ..MetricChange::default()
    };
    let mut notes = Vec::new();
    if let Some(owner) = &patch.owner {
        let (id, owner_name, active) =
            resolve_thread(runtime, &db, &project_id, project_key, owner).await?;
        if !active {
            return Err(format!(
                "{owner} is closed; a metric's owner is an active thread"
            ));
        }
        notes.push(format!("now owned by {owner_name}"));
        change.owner = Some((id, owner_name));
    }
    if let Some(alert) = &patch.alert {
        change.alert =
            Some(alert_rule(runtime, &db, &project_id, project_key, alert.as_ref()).await?);
        notes.push("its alert rule replaced, its state reset without a message".to_string());
    }
    if patch.sql.is_some() || patch.issue.is_some() {
        let sql = patch.sql.clone().or(metric.sql.clone()).unwrap_or_default();
        let issue = match &patch.issue {
            Some(issue) => issue.clone(),
            None => metric.validation_issue_uri.clone(),
        };
        let (validation, issue, deferred) =
            validate_sql(runtime, request, &sql, issue.as_deref()).await?;
        change.sql = patch.sql;
        change.validation_issue_uri = Some(issue);
        change.validation = Some(validation);
        if let Some(deferred) = deferred {
            notes.push(format!("{} {PENDING_READS}", deferred.describe()));
        }
    }
    if change.is_empty() {
        return Ok(format!("{uri} is unchanged"));
    }
    let mut summary = if notes.is_empty() {
        format!("Updated {uri}")
    } else {
        format!("Updated {uri}: {}", notes.join("; "))
    };
    let (criteria_project, criteria_metric) = (project_id.clone(), metric.name.clone());
    let judging = if !store::changes_reading(&metric, &change) {
        0
    } else {
        db.read(move |conn| {
            let (project, metric) = (criteria_project.clone(), criteria_metric.clone());
            Box::pin(async move {
                cairn_db::storage::criteria::judging_on_metric_conn(conn, &project, &metric).await
            })
        })
        .await
        .unwrap_or(0)
    };
    if judging > 0 {
        let (noun, verb) = match (judging, dry_run) {
            (1, true) => ("criterion", "would"),
            (1, false) => ("criterion", "will now"),
            (_, true) => ("criteria", "would"),
            (_, false) => ("criteria", "will now"),
        };
        summary.push_str(&format!(
            "\n{judging} {noun} judging this metric {verb} answer not enough data: this change starts a new definition generation inside their window."
        ));
    }
    if dry_run {
        return Ok(format!(
            "Would {}",
            summary.replacen("Updated", "update", 1)
        ));
    }
    commit_patch(&db, metric.id, metric.generation, actor, change, now_ms())
        .await?
        .map_err(|why| format!("{uri}: {why}"))?;
    wake_scheduler();
    announce(runtime, &project_id);
    Ok(summary)
}

pub async fn push_reading(
    runtime: &MeasurementRuntime,
    project_key: &str,
    name: &str,
    actor: &Actor,
    push: Push,
    dry_run: bool,
) -> Result<String, String> {
    let (db, project_id) = project_id(runtime, project_key).await?;
    let uri = metric_uri(project_key, name);
    let metric = load_named(&db, &project_id, name)
        .await
        .map_err(|why| format!("{uri}: {why}"))?;
    if !actor.may_change(&metric) {
        return Err(owner_refusal(&metric, &uri));
    }
    if metric.source != SourceKind::Push {
        return Err(format!(
            "{uri} is read from SQL on its schedule; only a push metric (push:true) takes pushed readings"
        ));
    }
    if dry_run {
        return Ok(format!(
            "Would record {} on {uri}",
            format_value(push.value)
        ));
    }
    let (recorded, nudges) = commit_push(
        &db,
        runtime.readings.clone(),
        metric.id,
        actor,
        push,
        now_ms(),
    )
    .await?
    .map_err(|why| format!("{uri}: {why}"))?;
    nudge_all(runtime, nudges);
    announce(runtime, &project_id);
    let mut summary = format!(
        "Recorded {} on {uri} (reading {})",
        with_unit(
            push_value(&recorded.reading),
            recorded.metric.unit.as_deref()
        ),
        recorded.reading.id
    );
    match recorded.transition {
        Some(Transition::Onset) => {
            summary.push_str("; its alert started holding and its recipients were told")
        }
        Some(Transition::Recovery) => {
            summary.push_str("; its alert stopped holding and its recipients were told")
        }
        None => {}
    }
    if let (Some(evidence), true) = (
        recorded.metric.alert_state.evidence_at_ms,
        recorded.metric.alert.is_some(),
    ) {
        if recorded.reading.at_ms < evidence {
            summary.push_str("; observed before the last reading that counted, so it is history and does not move the alert");
        }
    }
    Ok(summary)
}

pub(super) fn ownership_moved(metric: &Metric) -> String {
    format!(
        "it now belongs to {}; only its owner or the operator may change, retire or push to it",
        metric.owner_name
    )
}

#[doc(hidden)]
pub async fn commit_retire(
    db: &LocalDb,
    id: i64,
    actor: &Actor,
    now: i64,
) -> Result<Result<bool, String>, String> {
    let actor = actor.clone();
    db.write(move |conn| {
        let actor = actor.clone();
        Box::pin(async move {
            let metric = reload_conn(conn, id).await?;
            if !actor.may_change(&metric) {
                return Ok(Err(ownership_moved(&metric)));
            }
            store::retire_conn(conn, &metric, now).await.map(Ok)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn commit_patch(
    db: &LocalDb,
    id: i64,
    validated_generation: i64,
    actor: &Actor,
    change: MetricChange,
    now: i64,
) -> Result<Result<Metric, String>, String> {
    let actor = actor.clone();
    db.write(move |conn| {
        let (actor, change) = (actor.clone(), change.clone());
        Box::pin(async move {
            let metric = reload_conn(conn, id).await?;
            if !actor.may_change(&metric) {
                return Ok(Err(ownership_moved(&metric)));
            }
            if metric.generation != validated_generation {
                return Ok(Err(
                    "it changed while this patch was being checked; read it again and retry"
                        .to_string(),
                ));
            }
            if metric.status == MetricStatus::Retired {
                return Ok(Err("it is retired; define a new metric instead".to_string()));
            }
            store::apply_change_conn(conn, &metric, &change, now)
                .await
                .map(Ok)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn commit_push(
    db: &LocalDb,
    readings: Arc<dyn ReadingHost>,
    id: i64,
    actor: &Actor,
    push: Push,
    now: i64,
) -> Result<Result<(Recorded, Vec<(String, DeliveryUrgency)>), String>, String> {
    let actor = actor.clone();
    db.exclusive(move |conn| {
        let (actor, push, readings) = (actor.clone(), push.clone(), readings.clone());
        Box::pin(async move {
            let mut metric = reload_conn(conn, id).await?;
            if !actor.may_change(&metric) {
                return Ok(Err(ownership_moved(&metric)));
            }
            refresh_owner_conn(conn, &mut metric, now).await?;
            match metric.status {
                MetricStatus::Retired => {
                    return Ok(Err("it is retired and takes no readings".to_string()))
                }
                MetricStatus::OwnerUnavailable => {
                    return Ok(Err(
                        "its owner is unavailable, so it takes no readings until the operator transfers it (patch {owner})"
                            .to_string(),
                    ))
                }
                MetricStatus::Active => {}
            }
            let recorded = match store::accept_push_conn(conn, &metric, &push, now).await? {
                Ok(recorded) => recorded,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let mut nudges = deliver_conn(&*readings, conn, &recorded).await?;
            nudges.extend(
                readings.reading_recorded(
                    conn,
                    &recorded.metric,
                    &recorded.reading,
                    now,
                )
                .await?,
            );
            Ok(Ok((recorded, nudges)))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) fn push_value(reading: &Reading) -> f64 {
    reading.value.unwrap_or(f64::NAN)
}
