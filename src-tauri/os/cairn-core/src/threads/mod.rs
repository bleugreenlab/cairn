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
    if name == Some(intent_import::RETIRED_ARC_NAME) {
        format!("`cairn:~/arc` is retired. {THREAD_KEEPS_NO_ARTIFACTS}")
    } else {
        THREAD_KEEPS_NO_ARTIFACTS.to_string()
    }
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
                    .unwrap_or("claude"),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobOwner {
    Thread,
    Issue,
    Unknown,
}

pub(crate) async fn job_owner(db: &LocalDb, job_id: &str) -> JobOwner {
    let job_id = job_id.to_string();
    let query_job_id = job_id.clone();
    let row = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT execution_id, issue_id, thread_id FROM jobs WHERE id = ?1",
                        cairn_db::turso::params![query_job_id],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((
                    row.get::<Option<String>>(0)?,
                    row.get::<Option<String>>(1)?,
                    row.get::<Option<String>>(2)?,
                )))
            })
        })
        .await;
    let Ok(Some((execution_id, issue_id, thread_id))) = row else {
        return JobOwner::Unknown;
    };
    classify_owner(
        execution_id.as_deref(),
        issue_id.as_deref(),
        thread_id.as_deref(),
    )
}

pub(crate) fn owner_of_job(job: &crate::db_records::DbJob) -> JobOwner {
    classify_owner(
        job.execution_id.as_deref(),
        job.issue_id.as_deref(),
        job.thread_id.as_deref(),
    )
}

fn classify_owner(
    execution_id: Option<&str>,
    issue_id: Option<&str>,
    thread_id: Option<&str>,
) -> JobOwner {
    let issue_owned = execution_id.is_some() || issue_id.is_some();
    match (thread_id.is_some(), issue_owned) {
        (true, _) => JobOwner::Thread,
        (false, true) => JobOwner::Issue,
        (false, false) => JobOwner::Unknown,
    }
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

pub(crate) async fn compaction_capability_for_job(db: &LocalDb, job_id: &str) -> ThreadCompaction {
    match job_owner(db, job_id).await {
        JobOwner::Thread => ThreadCompaction::Enabled,
        _ => ThreadCompaction::Disabled,
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    async fn seed(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-issue','p',1,'An ordinary issue','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-thread','p','topic','active','none',1,1);
             INSERT INTO executions(id, issue_id, project_id, recipe_id, status, started_at, seq)
               VALUES ('e-issue','i-issue','p','build','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-issue','e-issue','i-issue','p','running','builder','builder',1,1);
             INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-thread','t-thread','p','running','thread','thread',1,1);",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn a_thread_job_compacts_and_an_ordinary_issue_job_does_not() {
        let db = seed("thread-capability-by-owner.db").await;

        assert_eq!(
            compaction_capability_for_job(&db, "j-issue").await,
            ThreadCompaction::Disabled
        );
    }

    #[tokio::test]
    async fn a_thread_that_has_delegated_is_still_thread_owned() {
        let db = seed("thread-owner-after-delegation.db").await;
        db.execute_script(
            "INSERT INTO executions(id, project_id, recipe_id, status, started_at, seq)
               VALUES ('e-delegated','p','delegation','running',1,1);
             UPDATE jobs SET execution_id = 'e-delegated' WHERE id = 'j-thread';",
        )
        .await
        .unwrap();

        assert_eq!(
            compaction_capability_for_job(&db, "j-thread").await,
            ThreadCompaction::Enabled
        );
        assert!(
            commit_refusal_for_job(&db, "j-thread").await.is_some(),
            "a thread still owns no branch after delegating"
        );
    }

    #[tokio::test]
    async fn a_task_carrying_the_thread_id_is_not_mistaken_for_its_session() {
        let db = seed("thread-session-identity.db").await;
        db.execute_script(
            "INSERT INTO jobs(id, thread_id, parent_job_id, project_id, status, uri_segment,
                              node_name, created_at, updated_at)
               VALUES ('j-task','t-thread','j-thread','p','running','survey-agent','Survey',9,9);",
        )
        .await
        .unwrap();

        let session = db
            .read(|conn| {
                Box::pin(async move {
                    cairn_core_base::threads::address::session_job_id_by_home_conn(
                        conn,
                        "prj",
                        &cairn_uri::ThreadHome::top("topic"),
                    )
                    .await
                })
            })
            .await
            .unwrap();
        assert_eq!(session.as_deref(), Some("j-thread"));
    }

    #[tokio::test]
    async fn a_closed_thread_keeps_a_live_session_but_establishes_no_new_one() {
        let db = seed("thread-closed-session.db").await;
        assert_eq!(
            ensure_thread_session(&db, "t-thread").await.unwrap(),
            "j-thread"
        );

        db.execute("UPDATE threads SET status='closed' WHERE id='t-thread'", ())
            .await
            .unwrap();
        assert_eq!(
            ensure_thread_session(&db, "t-thread").await.unwrap(),
            "j-thread",
            "a turn already running keeps resolving its own session"
        );

        db.execute("UPDATE jobs SET status='complete' WHERE id='j-thread'", ())
            .await
            .unwrap();
        ensure_thread_session(&db, "t-thread")
            .await
            .expect_err("a closed thread establishes nothing");
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM jobs WHERE thread_id='t-thread'", ())
                .await
                .unwrap(),
            Some(1),
            "a refused establishment creates no session job"
        );

        db.execute("UPDATE threads SET status='active' WHERE id='t-thread'", ())
            .await
            .unwrap();
        let recreated = ensure_thread_session(&db, "t-thread").await.unwrap();
        assert_ne!(recreated, "j-thread");
        assert_eq!(
            ensure_thread_session(&db, "t-thread").await.unwrap(),
            recreated,
            "and the reopened session is reused like any other"
        );
    }

    #[tokio::test]
    async fn only_a_closed_threads_session_job_is_dormant() {
        let db = seed("thread-recipient-eligibility.db").await;
        db.execute_script(
            "INSERT INTO jobs(id, thread_id, parent_job_id, project_id, status, uri_segment,
                              node_name, created_at, updated_at)
               VALUES ('j-task','t-thread','j-thread','p','running','survey','Survey',9,9);",
        )
        .await
        .unwrap();

        assert!(!is_dormant_thread_session(&db, "j-thread").await);
        assert!(!is_dormant_thread_session(&db, "j-task").await);

        db.execute("UPDATE threads SET status='closed' WHERE id='t-thread'", ())
            .await
            .unwrap();
        assert!(is_dormant_thread_session(&db, "j-thread").await);
        assert!(
            !is_dormant_thread_session(&db, "j-task").await,
            "a task the thread spawned is an ordinary job and keeps its delivery"
        );
        assert!(
            !is_dormant_thread_session(&db, "j-issue").await,
            "an ordinary issue job is untouched"
        );
        assert!(
            !is_dormant_thread_session(&db, "no-such-job").await,
            "an unresolvable job keeps the behaviour every non-thread job has"
        );

        db.execute("UPDATE threads SET status='active' WHERE id='t-thread'", ())
            .await
            .unwrap();
        assert!(!is_dormant_thread_session(&db, "j-thread").await);
    }

    #[tokio::test]
    async fn a_job_that_does_not_resolve_to_a_thread_commits_as_an_ordinary_issue() {
        let db = seed("thread-commit-refusal-unresolvable.db").await;
        assert_eq!(commit_refusal_for_job(&db, "j-issue").await, None);
        assert_eq!(commit_refusal_for_job(&db, "no-such-job").await, None);
    }
}
