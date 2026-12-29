pub mod aliases;
pub mod compaction;
pub mod crud;
pub mod db_grants;
pub mod db_store;
pub mod definition;
pub mod era_worker;
pub mod eras;
pub mod headlines;
pub mod intent_import;
pub mod moves;
pub mod namespace;
pub mod onboarding;
pub mod record;
pub mod reporting;
pub mod root;
pub mod search_rows;
pub mod store_import;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
pub(crate) use cairn_db::lineage::{is_dormant_thread_session, thread_status_conn};

pub use definition::{default_thread_definition, resolve_thread_definition, ThreadDefinition};

use cairn_core_base::storage::LocalDb;

pub async fn resolve_parent_thread_uri_conn(
    conn: &cairn_db::storage::TrackedConnection,
    uri: &str,
) -> cairn_core_base::storage::DbResult<Option<(String, String, String)>> {
    use cairn_uri::{parse_uri, CairnResource};
    let parsed = parse_uri(uri);
    let id = if let Some((project, home)) = parsed.as_ref().and_then(cairn_uri::thread_root) {
        cairn_db::lineage::thread_id_for_home_conn(conn, &project, &home).await?
    } else if let Some(CairnResource::Issue { project, number }) = &parsed {
        cairn_db::lineage::migrated_number_thread_id_conn(conn, project, *number).await?
    } else {
        None
    };
    let Some(id) = id else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "SELECT id, project_id, name FROM threads WHERE id = ?1",
            cairn_db::turso::params![id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some((
            row.get::<String>(0)?,
            row.get::<String>(1)?,
            row.get::<String>(2)?,
        ))),
        None => Ok(None),
    }
}

pub async fn ensure_thread_session(db: &LocalDb, thread_id: &str) -> Result<String, String> {
    let thread_id = thread_id.to_string();
    db.write(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move { ensure_thread_session_conn(conn, &thread_id, None).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) fn closed_thread_refusal(thread_id: &str) -> String {
    format!("thread is closed: {thread_id}")
}

pub(crate) async fn thread_is_active(db: &LocalDb, thread_id: &str) -> Result<bool, String> {
    let thread_id = thread_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move { thread_status_conn(conn, &thread_id).await })
    })
    .await
    .map(|status| status.is_some_and(|status| status.is_active()))
    .map_err(|error| error.to_string())
}

pub(crate) fn is_dormant_thread_session_sync(db: &LocalDb, job_id: &str) -> bool {
    let job_id = job_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        Ok(is_dormant_thread_session(db, &job_id).await)
    })
    .unwrap_or(false)
}

pub(crate) fn dormant_thread_refusal() -> String {
    "This thread is closed, so it takes no new work. Reopen it to continue.".to_string()
}

pub use cairn_db::lineage::SESSION_JOB_SHAPE;

pub(crate) async fn thread_id_by_home_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> cairn_core_base::storage::DbResult<Option<String>> {
    cairn_db::lineage::thread_id_for_home_in_project_conn(conn, project_id, home).await
}

use cairn_core_base::threads::address::resolve_thread_home;

pub async fn active_thread_by_home(
    db: &cairn_core_base::storage::LocalDb,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> cairn_core_base::storage::DbResult<Option<cairn_db::lineage::ResolvedThread>> {
    let Some(resolved) = resolve_thread_home(db, project_key, home).await? else {
        return Ok(None);
    };
    let active = thread_is_active(db, &resolved.thread_id)
        .await
        .map_err(cairn_core_base::storage::DbError::Internal)?;
    Ok(active.then_some(resolved))
}

pub async fn active_thread_in_project(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> cairn_core_base::storage::DbResult<Option<cairn_db::lineage::ResolvedThread>> {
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
        .map_err(cairn_core_base::storage::DbError::Internal)?;
    Ok(active.then_some(resolved))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenThread {
    pub thread_id: String,
    pub home: cairn_uri::ThreadHome,
}

pub async fn oldest_open_thread(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
) -> cairn_core_base::storage::DbResult<Option<OpenThread>> {
    Ok(db
        .oldest_open_thread(project_id)
        .await?
        .map(|(thread_id, name)| OpenThread {
            thread_id,
            home: cairn_uri::ThreadHome::top(name),
        }))
}

pub(crate) async fn thread_id_for_coordinate_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> cairn_core_base::storage::DbResult<String> {
    let canonical_key = cairn_uri::canonical_project(project_key);
    let project_id = cairn_db::storage::address_lookup::project_id(conn, project_key)
        .await?
        .ok_or_else(|| {
            cairn_core_base::storage::DbError::Internal(format!(
                "No project found with key '{canonical_key}'"
            ))
        })?;
    thread_id_by_home_conn(conn, &project_id, home)
        .await?
        .ok_or_else(|| {
            cairn_core_base::storage::DbError::Internal(format!(
                "Thread '{}' not found in {canonical_key}",
                home.path()
            ))
        })
}

pub(crate) async fn live_session_job_id_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> cairn_core_base::storage::DbResult<Option<String>> {
    let mut existing = conn
        .query(
            &format!(
                "SELECT j.id FROM jobs j
                 WHERE j.thread_id = ?1 AND {SESSION_JOB_SHAPE}
                   AND j.status NOT IN ('complete','failed','cancelled')
                 ORDER BY j.created_at DESC LIMIT 1"
            ),
            cairn_db::turso::params![thread_id],
        )
        .await?;
    existing
        .next()
        .await?
        .map(|row| row.get::<String>(0))
        .transpose()
        .map_err(Into::into)
}

pub(crate) const THREAD_KEEPS_NO_ARTIFACTS: &str = "A thread keeps no artifacts: its intent is `cairn:~/db/intent/1`, its running record `cairn:~/db/journal` (cairn://skills/thread-db); broadcast goes to `cairn://posts`.";

pub fn thread_artifact_refusal(name: Option<&str>) -> String {
    if name == Some(cairn_core_base::threads::RETIRED_ARC_NAME) {
        format!("`cairn:~/arc` is retired. {THREAD_KEEPS_NO_ARTIFACTS}")
    } else {
        THREAD_KEEPS_NO_ARTIFACTS.to_string()
    }
}

// WHY: sessions.backend is NOT NULL and defaults to 'claude', and a session born without a
// model has no provider until the first launch selects one.
pub const UNROUTED_PROVIDER: &str = "unrouted";

// WHY: writes no model or selection, so the first turn still chooses from what is available then.
pub async fn route_initial_provider(orch: &crate::orchestrator::Orchestrator, thread_id: &str) {
    if let Err(error) = try_route_initial_provider(orch, thread_id).await {
        log::info!("thread {thread_id} starts with no provider routed: {error}");
    }
}

async fn try_route_initial_provider(
    orch: &crate::orchestrator::Orchestrator,
    thread_id: &str,
) -> Result<(), String> {
    let db = &orch.db.local;
    let Some(job_id) = crud::session_job_id(db, thread_id)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    let waiting = db
        .query_opt_i64(
            "SELECT 1 FROM jobs j JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1 AND j.model IS NULL AND s.backend = ?2",
            cairn_db::turso::params![job_id.as_str(), UNROUTED_PROVIDER],
        )
        .await
        .map_err(|error| error.to_string())?;
    if waiting.is_none() {
        return Ok(());
    }
    let (probe_orch, probe_job) = (orch.clone(), job_id.clone());
    let probe = tokio::task::spawn_blocking(move || {
        crate::execution::jobs::probe_launch(&probe_orch, &probe_job)
    })
    .await
    .map_err(|error| error.to_string())??;
    let Some(backend) = probe.backend else {
        return Ok(());
    };
    db.execute(
        "UPDATE sessions SET backend = ?1
          WHERE id = (SELECT current_session_id FROM jobs WHERE id = ?2 AND model IS NULL)
            AND backend = ?3 AND backend_id IS NULL AND status = 'open'",
        cairn_db::turso::params![backend.as_str(), job_id.as_str(), UNROUTED_PROVIDER],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub async fn ensure_thread_session_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
    model: Option<&crate::models::ModelSelection>,
) -> cairn_core_base::storage::DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT project_id, definition, status FROM threads WHERE id = ?1",
            cairn_db::turso::params![thread_id],
        )
        .await?;
    let row = rows.next().await?.ok_or_else(|| {
        cairn_core_base::storage::DbError::Internal(format!("thread not found: {thread_id}"))
    })?;
    let project_id = row.get::<String>(0)?;
    let stored_definition = row.get::<Option<String>>(1)?;
    let status = crate::models::ThreadStatus::parse(&row.get::<String>(2)?)
        .map_err(cairn_core_base::storage::DbError::Row)?;
    drop(rows);
    let definition = resolve_thread_definition(stored_definition.as_deref())
        .map_err(cairn_core_base::storage::DbError::Row)?;

    let existing_job_id = live_session_job_id_conn(conn, thread_id).await?;
    let job_id = if let Some(job_id) = existing_job_id {
        job_id
    } else if !status.is_active() {
        return Err(cairn_core_base::storage::DbError::Internal(
            closed_thread_refusal(thread_id),
        ));
    } else {
        let job_id = cairn_common::ids::mint_child(thread_id);
        let session_id = cairn_common::ids::mint_session_id().into_string();
        let now = chrono::Utc::now().timestamp() as i32;
        conn.execute(
            "INSERT INTO jobs (
                id, thread_id, project_id, status, agent_config_id,
                current_session_id, output_contract, node_name, uri_segment,
                branch, execution_id, issue_id, model, created_at, updated_at
             ) VALUES (?1, ?2, ?3, 'idle', ?4, ?5, NULL, 'thread', 'thread',
                       NULL, NULL, NULL, ?6, ?7, ?7)",
            cairn_db::turso::params![
                job_id.as_str(),
                thread_id,
                project_id.as_str(),
                definition.agent.as_str(),
                session_id.as_str(),
                model.map(|selection| selection.model.as_str()),
                now,
            ],
        )
        .await?;
        conn.execute(
            "INSERT INTO sessions (
                id, job_id, backend, status, sequence, created_at, updated_at
             ) VALUES (?1, ?2, ?3, 'open', 1, ?4, ?4)",
            cairn_db::turso::params![
                session_id.as_str(),
                job_id.as_str(),
                model
                    .map(|selection| selection.backend.as_str())
                    .unwrap_or(UNROUTED_PROVIDER),
                now
            ],
        )
        .await?;
        job_id
    };
    crate::orchestrator::wakes::seed_default_job_subscriptions_conn(conn, &job_id).await?;
    crate::orchestrator::wakes::rebuild_derived_thread_subscriptions_conn(
        conn,
        &job_id,
        &definition.triggers,
    )
    .await?;
    Ok(job_id)
}

use cairn_core_base::routing::classify_owner;
pub(crate) use cairn_core_base::routing::{job_owner, JobOwner};

pub(crate) fn owner_of_job(job: &crate::db_records::DbJob) -> JobOwner {
    classify_owner(
        job.execution_id.as_deref(),
        job.issue_id.as_deref(),
        job.thread_id.as_deref(),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadCompaction {
    Enabled,
    Disabled,
}

impl ThreadCompaction {
    pub fn is_enabled(self) -> bool {
        self == ThreadCompaction::Enabled
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub async fn compaction_capability_for_job_for_test(
    db: &LocalDb,
    job_id: &str,
) -> ThreadCompaction {
    compaction_capability_for_job(db, job_id).await
}

pub(crate) async fn compaction_capability_for_job(db: &LocalDb, job_id: &str) -> ThreadCompaction {
    match job_owner(db, job_id).await {
        JobOwner::Thread => ThreadCompaction::Enabled,
        _ => ThreadCompaction::Disabled,
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub async fn commit_refusal_for_job_for_test(db: &LocalDb, job_id: &str) -> Option<String> {
    commit_refusal_for_job(db, job_id).await
}

pub(crate) async fn commit_refusal_for_job(db: &LocalDb, job_id: &str) -> Option<String> {
    if job_owner(db, job_id).await != JobOwner::Thread {
        return None;
    }
    Some(
        "Refusing to commit from a thread-owned job. A thread owns no branch, so this batch is running ON the project's base branch — a commit_msg here would land on the default branch directly, with no pull request and no review surface. Repository changes go through a child issue: file one and let its builder commit. Re-send without commit_msg only when no tracked file change should persist."
            .to_string(),
    )
}

pub(crate) use cairn_db::lineage::inherited_thread_id_conn;
