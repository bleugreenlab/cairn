//! Project-scoped thread address lookups.

/// Resolve a thread home through a routed database handle, within a
/// project known by id.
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

/// Resolve a thread home through a routed database handle, addressed by project key.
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

/// The thread `home` names in the project with key `project_key`, current or
/// former address alike, with what the resolution went through.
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

/// The one answer to "which job runs this thread's session", addressed the way
/// a URI addresses a thread.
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
    // The session job the thread recorded (`threads.session_job_id`), by the
    // thread's primary key.
    Ok(cairn_db::storage::address_lookup::THREAD_SESSION_JOB
        .fetch_one(conn, (thread_id.as_str(),))
        .await?
        .map(|row| row.get::<Option<String>>(0))
        .transpose()?
        .flatten())
}

/// The one answer to "which job is this thread's task", addressed the way a URI
/// addresses one: `cairn://p/{project}/{thread}/task/{segment}`.
///
/// The inverse of the thread-task arm of `home_uri_for_job_conn`, which names a
/// task by walking parent → thread; walking the same edge back is what keeps
/// address and resolution from drifting apart.
///
/// Deliberately narrower than the namer in one respect: the namer reaches its
/// thread through `COALESCE(j.thread_id, parent.thread_id)`, so a non-session job
/// carrying a thread id DIRECTLY — which every pre-cutover job migration 0157
/// re-pointed does — is also named `.../task/{segment}`, while this requires the
/// parent to be a session. Those jobs resolve as not-found here. That is no
/// regression (the coordinate refused them outright before) and it keeps one job
/// from being reachable by two routes, but it does mean "inverse" holds for jobs
/// the live delegation path creates, not for every job the namer can name.
///
/// Resolving through the parent rather than the thread's newest session lets a
/// task outlive the session that spawned it. That is only safe because
/// `allocate_child_task_segment` reserves a thread task's segment across every
/// session of the thread, so the `(thread, segment)` pair this keys on is unique
/// and the `LIMIT 1` below is belt-and-braces rather than a tiebreak that picks.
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
    // `j` is bound to the SESSION here, not to the task, so `SESSION_JOB_SHAPE`
    // applies to it verbatim; the task is `child`.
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
