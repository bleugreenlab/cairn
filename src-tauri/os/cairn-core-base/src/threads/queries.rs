use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::error::CairnError;
use cairn_db::turso::params;
use cairn_domain::{Thread, ThreadStatus};

const COLUMNS: &str = "id, project_id, name, jurisdiction, status, attention,
    definition, created_at, updated_at,
    (SELECT MAX(i.updated_at) FROM issues i
     WHERE i.parent_thread_id = threads.id AND i.dismissed_at IS NULL),
    (SELECT COUNT(*) FROM issues i
     WHERE i.parent_thread_id = threads.id AND i.dismissed_at IS NULL
       AND i.status IN ('active', 'waiting')),
    parent_thread_id,
    (SELECT parent.name FROM threads parent WHERE parent.id = threads.parent_thread_id)";

fn from_row(row: &cairn_db::turso::Row) -> DbResult<Thread> {
    Ok(Thread {
        id: row.text(0)?,
        project_id: row.text(1)?,
        name: row.text(2)?,
        jurisdiction: row.opt_text(3)?,
        status: ThreadStatus::parse(&row.text(4)?).map_err(DbError::Row)?,
        attention: row.text(5)?,
        definition: row.opt_text(6)?,
        created_at: row.i64(7)?,
        updated_at: row.i64(8)?,
        last_child_activity_at: row.opt_i64(9)?,
        active_child_count: row.i64(10)?,
        parent_thread_id: row.opt_text(11)?,
        parent_name: row.opt_text(12)?,
    })
}

/// A thread row's address home: `name`, or `parent/name` for a child.
pub fn home_of(thread: &Thread) -> cairn_uri::ThreadHome {
    cairn_db::lineage::thread_home(thread.name.clone(), thread.parent_name.clone())
}

pub async fn get_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
) -> DbResult<Option<Thread>> {
    let sql = format!("SELECT {COLUMNS} FROM threads WHERE id = ?1");
    let mut rows = conn.query(&sql, params![id]).await?;
    rows.next().await?.map(|row| from_row(&row)).transpose()
}

pub async fn get(db: &LocalDb, id: &str) -> Result<Option<Thread>, CairnError> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move { get_conn(conn, &id).await })
    })
    .await
    .map_err(CairnError::from)
}

/// Every thread in a project, closed ones included.
///
/// Deliberately unfiltered: this is the lookup that resolves a thread by name
/// for a rename, a reopen, or a delete, and a closed thread that could not be
/// found could never be reopened. Surfaces that enumerate threads for ATTENTION
/// — the sidebar, the `cairn://p/<project>/threads` collection, the injected
/// Project Threads block — apply the active predicate themselves.
pub async fn list(db: &LocalDb, project_id: &str) -> Result<Vec<Thread>, CairnError> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let sql = format!("SELECT {COLUMNS} FROM threads WHERE project_id = ?1 ORDER BY name");
            let mut rows = conn.query(&sql, params![project_id]).await?;
            let mut threads = Vec::new();
            while let Some(row) = rows.next().await? {
                threads.push(from_row(&row)?);
            }
            Ok(threads)
        })
    })
    .await
    .map_err(CairnError::from)
}

/// The project's thread at `home`, closed ones included (see [`list`]).
pub async fn by_home(
    db: &LocalDb,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Thread, String> {
    let not_found = || format!("Thread '{}' not found", home.path());
    let id = super::address::thread_id_in_project(db, project_id, home)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(not_found)?;
    get(db, &id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(not_found)
}

pub async fn list_children_conn(
    conn: &cairn_db::storage::TrackedConnection,
    parent_id: &str,
) -> DbResult<Vec<Thread>> {
    let sql = format!("SELECT {COLUMNS} FROM threads WHERE parent_thread_id = ?1 ORDER BY name");
    let mut rows = conn.query(&sql, params![parent_id]).await?;
    let mut children = Vec::new();
    while let Some(row) = rows.next().await? {
        children.push(from_row(&row)?);
    }
    Ok(children)
}
