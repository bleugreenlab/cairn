pub async fn thread_id_in_project(
    db: &crate::storage::LocalDb,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> crate::storage::DbResult<Option<String>> {
    let project_id = project_id.to_string();
    let home = home.clone();
    db.read(move |conn| {
        let project_id = project_id.clone();
        let home = home.clone();
        Box::pin(async move {
            cairn_db::lineage::thread_id_for_home_in_project_conn(conn, &project_id, &home).await
        })
    })
    .await
}

pub async fn thread_id_by_home(
    db: &crate::storage::LocalDb,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> crate::storage::DbResult<Option<String>> {
    let project_key = project_key.to_string();
    let home = home.clone();
    db.read(move |conn| {
        let project_key = project_key.clone();
        let home = home.clone();
        Box::pin(async move {
            cairn_db::lineage::thread_id_for_home_conn(conn, &project_key, &home).await
        })
    })
    .await
}

pub async fn resolve_thread_home(
    db: &crate::storage::LocalDb,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> crate::storage::DbResult<Option<cairn_db::lineage::ResolvedThread>> {
    let project_key = project_key.to_string();
    let home = home.clone();
    db.read(move |conn| {
        let project_key = project_key.clone();
        let home = home.clone();
        Box::pin(async move {
            cairn_db::lineage::resolve_thread_home_conn(conn, &project_key, &home).await
        })
    })
    .await
}

pub async fn session_job_id_by_home_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> crate::storage::DbResult<Option<String>> {
    let Some(thread_id) =
        cairn_db::lineage::thread_id_for_home_conn(conn, project_key, home).await?
    else {
        return Ok(None);
    };
    Ok(cairn_db::storage::address_lookup::THREAD_SESSION_JOB
        .fetch_one(conn, (thread_id.as_str(),))
        .await?
        .map(|row| row.get::<Option<String>>(0))
        .transpose()?
        .flatten())
}

pub async fn task_job_id_by_home_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
    task_segment: &str,
) -> crate::storage::DbResult<Option<String>> {
    let Some(thread_id) =
        cairn_db::lineage::thread_id_for_home_conn(conn, project_key, home).await?
    else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            &format!(
                "SELECT child.id FROM jobs child
                 JOIN jobs j ON j.id = child.parent_job_id
                 WHERE j.thread_id = ?1 AND child.uri_segment = ?2
                   AND {session_job_shape}
                 ORDER BY child.created_at DESC, child.rowid DESC LIMIT 1",
                session_job_shape = cairn_db::lineage::SESSION_JOB_SHAPE
            ),
            cairn_db::turso::params![thread_id, task_segment],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| row.get::<String>(0))
        .transpose()
        .map_err(Into::into)
}

pub async fn thread_is_active(
    db: &crate::storage::LocalDb,
    thread_id: &str,
) -> Result<bool, String> {
    let thread_id = thread_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move { cairn_db::lineage::thread_status_conn(conn, &thread_id).await })
    })
    .await
    .map(|status| status.is_some_and(|status| status.is_active()))
    .map_err(|error| error.to_string())
}

pub async fn active_thread_in_project(
    db: &crate::storage::LocalDb,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> crate::storage::DbResult<Option<cairn_db::lineage::ResolvedThread>> {
    let project_id = project_id.to_string();
    let home = home.clone();
    let resolved = db
        .read(move |conn| {
            let project_id = project_id.clone();
            let home = home.clone();
            Box::pin(async move {
                cairn_db::lineage::resolve_thread_home_in_project_conn(conn, &project_id, &home)
                    .await
            })
        })
        .await?;
    let Some(resolved) = resolved else {
        return Ok(None);
    };
    let active = thread_is_active(db, &resolved.thread_id)
        .await
        .map_err(crate::storage::DbError::Internal)?;
    Ok(active.then_some(resolved))
}
