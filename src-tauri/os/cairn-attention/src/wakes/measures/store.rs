use super::*;
use cairn_db::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;

pub(super) const DUE_PAGE: i64 = 32;

pub(super) const SELECT_MEASURE: &str =
    "SELECT id, home_id, due_at, source, sql, reason, issue_uri, state, \
     outcome, fired_at, created_by, created_at, validation, validation_error, \
     live_target, live_project, live_delay_secs, live_at, live_cancel_reason FROM wake_measures";

pub(super) fn measure_from_row(row: &cairn_db::turso::Row) -> Result<WakeMeasure, DbError> {
    Ok(WakeMeasure {
        id: row.text(0)?,
        home_id: row.text(1)?,
        due_at: row.i64(2)?,
        source: row.text(3)?,
        sql: row.text(4)?,
        reason: row.text(5)?,
        issue_uri: row.opt_text(6)?,
        state: row.text(7)?,
        outcome: row.opt_text(8)?,
        fired_at: row.opt_i64(9)?,
        created_by: row.text(10)?,
        created_at: row.i64(11)?,
        validation: MeasureValidation::parse(&row.text(12)?)?,
        validation_error: row.opt_text(13)?,
        live_target: row.opt_text(14)?,
        live_project: row.opt_text(15)?,
        live_delay_secs: row.opt_i64(16)?,
        live_at: row.opt_i64(17)?,
        live_cancel_reason: row.opt_text(18)?,
    })
}

pub(super) async fn query_measures(
    db: &LocalDb,
    sql: String,
    bind: Vec<cairn_db::turso::Value>,
) -> Result<Vec<WakeMeasure>, String> {
    db.read(move |conn| {
        let sql = sql.clone();
        let bind = bind.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, bind).await?;
            let mut measures = Vec::new();
            while let Some(row) = rows.next().await? {
                measures.push(measure_from_row(&row)?);
            }
            Ok(measures)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn list_wake_measures(db: &LocalDb, thread_id: &str) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE home_kind = 'thread' AND home_id = ?1 \
             ORDER BY state = 'fired', due_at, id"
        ),
        vec![thread_id.into()],
    )
    .await
}

pub async fn create_wake_measure(
    db: &LocalDb,
    thread_id: &str,
    spec: MeasureSpec,
    created_by: &str,
) -> Result<WakeMeasure, String> {
    insert_wake_measure(db, thread_id, spec, created_by, None).await
}

pub async fn create_live_wake_measure(
    db: &LocalDb,
    thread_id: &str,
    spec: MeasureSpec,
    created_by: &str,
    target: &str,
    project: &str,
    delay_secs: i64,
) -> Result<WakeMeasure, String> {
    if !(0..=MAX_MEASURE_DELAY_SECS).contains(&delay_secs) {
        return Err("A live measurement needs a delay between zero and 180 days".into());
    }
    insert_wake_measure(
        db,
        thread_id,
        spec,
        created_by,
        Some((target, project, delay_secs)),
    )
    .await
}

pub(super) async fn insert_wake_measure(
    db: &LocalDb,
    thread_id: &str,
    spec: MeasureSpec,
    created_by: &str,
    live: Option<(&str, &str, i64)>,
) -> Result<WakeMeasure, String> {
    if spec.reason.trim().is_empty() {
        return Err("Measure reason cannot be empty".into());
    }
    if !matches!(created_by, "agent" | "user" | "system") {
        return Err("Measure creator must be agent, user, or system".into());
    }
    let measure = WakeMeasure {
        id: uuid::Uuid::new_v4().to_string(),
        home_id: thread_id.to_string(),
        due_at: if live.is_some() { 0 } else { spec.due_at },
        source: spec.source,
        sql: spec.sql.trim().to_string(),
        reason: spec.reason.trim().to_string(),
        issue_uri: spec.issue_uri,
        state: "pending".into(),
        outcome: None,
        fired_at: None,
        created_by: created_by.to_string(),
        created_at: chrono::Utc::now().timestamp(),
        validation: spec.validation,
        validation_error: None,
        live_target: live.map(|(target, _, _)| target.to_owned()),
        live_project: live.map(|(_, project, _)| project.to_owned()),
        live_delay_secs: live.map(|(_, _, delay)| delay),
        live_at: None,
        live_cancel_reason: None,
    };
    let saved = measure.clone();
    db.write(move |conn| {
        let m = saved.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM threads WHERE id = ?1",
                    params![m.home_id.as_str()],
                )
                .await?;
            let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            if status.as_deref() != Some("active") {
                return Err(DbError::Internal(format!(
                    "thread is not active: {}",
                    m.home_id
                )));
            }
            conn.execute(
                "INSERT INTO wake_measures (id, home_kind, home_id, due_at, source, sql, reason, \
                 issue_uri, state, created_by, created_at, updated_at, validation, \
                 live_target, live_project, live_delay_secs) \
                 VALUES (?1, 'thread', ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8, ?9, ?9, ?10, ?11, ?12, ?13)",
                params![
                    m.id.as_str(),
                    m.home_id.as_str(),
                    m.due_at,
                    m.source.as_str(),
                    m.sql.as_str(),
                    m.reason.as_str(),
                    m.issue_uri.as_deref(),
                    m.created_by.as_str(),
                    m.created_at,
                    m.validation.as_str(),
                    m.live_target.as_deref(),
                    m.live_project.as_deref(),
                    m.live_delay_secs
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(measure)
}

pub async fn delete_wake_measure(db: &LocalDb, thread_id: &str, id: &str) -> Result<bool, String> {
    let (thread_id, id) = (thread_id.to_string(), id.to_string());
    db.write(move |conn| {
        let (thread_id, id) = (thread_id.clone(), id.clone());
        Box::pin(async move {
            Ok(conn
                .execute(
                    "DELETE FROM wake_measures \
                     WHERE id = ?1 AND home_kind = 'thread' AND home_id = ?2",
                    params![id.as_str(), thread_id.as_str()],
                )
                .await?
                > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) const PENDING_LIVE: &str =
    "state = 'pending' AND live_target IS NOT NULL AND live_at IS NULL";
pub(super) const PENDING_DUE: &str =
    "state = 'pending' AND (live_target IS NULL OR live_at IS NOT NULL)";

pub async fn pending_live_measures(db: &LocalDb) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!("{SELECT_MEASURE} WHERE {PENDING_LIVE} ORDER BY id"),
        Vec::new(),
    )
    .await
}

pub async fn latch_live_measure(db: &LocalDb, id: &str, live_at: i64) -> Result<bool, String> {
    db.execute(
        format!(
            "UPDATE wake_measures SET live_at = ?1, due_at = ?1 + live_delay_secs, updated_at = ?2 \
             WHERE id = ?3 AND {PENDING_LIVE}"
        ),
        params![live_at, chrono::Utc::now().timestamp(), id],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(|error| error.to_string())
}

pub async fn next_measure_due(db: &LocalDb) -> Result<Option<i64>, String> {
    db.query_opt_i64(
        format!("SELECT MIN(due_at) FROM wake_measures WHERE {PENDING_DUE}"),
        (),
    )
    .await
    .map_err(|error| error.to_string())
}

pub(super) async fn due_measures(db: &LocalDb, now: i64) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE {PENDING_DUE} AND due_at <= ?1 \
             ORDER BY due_at, id LIMIT {DUE_PAGE}"
        ),
        vec![now.into()],
    )
    .await
}

pub(super) async fn validation_pending_measures(db: &LocalDb) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE state = 'pending' AND validation = 'pending' \
             ORDER BY due_at, id"
        ),
        Vec::new(),
    )
    .await
}
