use cairn_common::identity::AppearanceSnapshot;
use cairn_common::requests::check_project_preferences_size;
use cairn_db::storage::requests as store;

use crate::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectPreferences {
    pub project_id: String,
    pub project_key: String,
    pub body: String,
    pub revision: i64,
    pub updated_at: Option<i64>,
}

pub async fn by_key(db: &LocalDb, key: &str) -> DbResult<Option<ProjectPreferences>> {
    let key = key.to_string();
    db.read(move |conn| {
        let key = key.clone();
        Box::pin(async move { read_conn(conn, "lower(key) = lower(?1)", &key).await })
    })
    .await
}

pub async fn by_id(db: &LocalDb, project_id: &str) -> DbResult<Option<ProjectPreferences>> {
    let project_id = project_id.to_string();
    db.read(move |conn| {
        let project_id = project_id.clone();
        Box::pin(async move { read_conn(conn, "id = ?1", &project_id).await })
    })
    .await
}

async fn read_conn(
    conn: &TrackedConnection,
    predicate: &str,
    value: &str,
) -> DbResult<Option<ProjectPreferences>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT id, key, preferences, preferences_revision, preferences_updated_at
                 FROM projects WHERE {predicate}"
            ),
            (value,),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            Ok(ProjectPreferences {
                project_id: row.text(0)?,
                project_key: row.text(1)?,
                body: row.text(2)?,
                revision: row.i64(3)?,
                updated_at: row.opt_i64(4)?,
            })
        })
        .transpose()
}

// WHY: Saving and closing the proposals it overtakes share the caller's transaction, so no
// open card can describe a base that is already gone.
pub async fn save_conn(
    conn: &TrackedConnection,
    project_id: &str,
    expected_revision: i64,
    body: &str,
    appearance: AppearanceSnapshot,
    now: i64,
) -> DbResult<ProjectPreferences> {
    check_project_preferences_size(body.len()).map_err(DbError::Row)?;
    let current = read_conn(conn, "id = ?1", project_id)
        .await?
        .ok_or_else(|| DbError::Row("the project no longer exists".into()))?;
    if current.revision != expected_revision {
        return Err(DbError::Row(
            "the saved project preferences changed since this edit began; nothing was saved".into(),
        ));
    }
    if current.body == body {
        return Ok(current);
    }
    let revision = expected_revision + 1;
    conn.execute(
        "UPDATE projects SET preferences = ?2, preferences_revision = ?3, preferences_updated_at = ?4
         WHERE id = ?1",
        cairn_db::turso::params![project_id, body, revision, now],
    )
    .await?;
    store::stale_preferences_proposals_conn(
        conn,
        project_id,
        &cairn_uri::build_project_preferences_uri(&current.project_key),
        revision,
        appearance,
        now,
    )
    .await?;
    Ok(ProjectPreferences {
        body: body.to_string(),
        revision,
        updated_at: Some(now),
        ..current
    })
}

pub async fn close_overtaken_conn(
    conn: &TrackedConnection,
    project_id: &str,
    appearance: AppearanceSnapshot,
    now: i64,
) -> DbResult<()> {
    let Some(saved) = read_conn(conn, "id = ?1", project_id).await? else {
        return Ok(());
    };
    store::stale_preferences_proposals_conn(
        conn,
        project_id,
        &cairn_uri::build_project_preferences_uri(&saved.project_key),
        saved.revision,
        appearance,
        now,
    )
    .await
}

pub async fn save(
    db: &LocalDb,
    project_id: &str,
    expected_revision: i64,
    body: &str,
    appearance: AppearanceSnapshot,
    now: i64,
) -> DbResult<ProjectPreferences> {
    let (project_id, body) = (project_id.to_string(), body.to_string());
    db.exclusive(move |conn| {
        let (project_id, body, appearance) = (project_id.clone(), body.clone(), appearance.clone());
        Box::pin(async move {
            save_conn(conn, &project_id, expected_revision, &body, appearance, now).await
        })
    })
    .await
}
