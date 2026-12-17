//! Resolution-cleanup fixtures, shared by the engine's own tests and by the
//! callback host's test binary. A resolved issue holding a running terminal
//! ([`stuck_orchestrator`]) settles through the terminal stop, which only the
//! callback surface performs, so its tests run where that host is installed.

use std::path::Path;
use std::sync::Arc;

use cairn_db::storage::RowExt;

use crate::orchestrator::Orchestrator;
use crate::transitions::Resolution;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};

/// The clock a pass is run at, in unix milliseconds.
pub const NOW: i64 = 1_800_000_000_000;

const FIXTURE: &str = "
    INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
    INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
      VALUES('p','w','P','p','',1,1);
    INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
      VALUES('open','p',1,'O','active',1,1),('done','p',2,'D','merged',1,1);
    INSERT INTO jobs(id,project_id,issue_id,parent_job_id,branch,base_branch,status,created_at,updated_at)
      VALUES('open-job','p','open',NULL,'agent/open','main','running',1,1),
            ('done-job','p','done',NULL,'agent/done','main','complete',1,1),
            ('child','p',NULL,'done-job',NULL,NULL,'running',1,1),
            ('dependent','p','open',NULL,'agent/dependent','agent/done','running',1,1);";

/// A migrated database with an open issue `open` (`open-job`, and
/// `dependent` cut from `agent/done`) and a merged issue `done` (`done-job`
/// and its delegated `child`).
pub async fn fixture(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(FIXTURE).await.unwrap();
    db
}

pub fn orchestrator(db: LocalDb, root: &Path) -> Orchestrator {
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(db), search)),
        Arc::new(TestServicesBuilder::new().build()),
        root.to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .build()
}

/// Enrol a fixture issue resolved by raw SQL as owing just its resources.
pub async fn record(db: &LocalDb, issue: &str) {
    let issue = issue.to_string();
    db.write(|conn| {
        let issue = issue.clone();
        Box::pin(async move { super::record_acquisition(conn, &issue, Resolution::Merged).await })
    })
    .await
    .unwrap();
}

/// An entry's retry schedule: (attempts, retry_at_ms, pending_reason).
pub async fn schedule(
    db: &LocalDb,
    kind: &str,
    subject: &str,
) -> (i64, Option<i64>, Option<String>) {
    db.query_opt(
        "SELECT attempts, retry_at_ms, pending_reason FROM resolution_cleanups
         WHERE kind=?1 AND subject_id=?2",
        (kind.to_string(), subject.to_string()),
        |row| Ok((row.i64(0)?, row.opt_i64(1)?, row.opt_text(2)?)),
    )
    .await
    .unwrap()
    .expect("the entry is still owed")
}

/// A resolved issue holding a running terminal that no executor answers for,
/// so its stop is never confirmed: an owed cleanup no pass can finish.
pub async fn stuck_orchestrator(name: &str, root: &Path) -> Orchestrator {
    let db = fixture(name).await;
    db.execute(
        "INSERT INTO job_terminals(id,job_id,project_id,session_id,command,status,created_at,slug)
         VALUES('terminal','done-job','p','session','sleep 100','running',1,'watch')",
        (),
    )
    .await
    .unwrap();
    record(&db, "done").await;
    orchestrator(db, root)
}

/// Observe the durable phase marks without exposing the cleanup entry itself.
#[derive(Debug, PartialEq, Eq)]
pub struct IssueMarks {
    pub tail_settled_at_ms: Option<i64>,
    pub teardown_settled_at_ms: Option<i64>,
    pub scratch_settled_at_ms: Option<i64>,
}

pub async fn issue_entry(
    db: &LocalDb,
    issue_id: &str,
) -> cairn_core_base::storage::DbResult<Option<IssueMarks>> {
    Ok(super::issue_entry(db, issue_id)
        .await?
        .map(|entry| IssueMarks {
            tail_settled_at_ms: entry.tail_settled_at_ms,
            teardown_settled_at_ms: entry.teardown_settled_at_ms,
            scratch_settled_at_ms: entry.scratch_settled_at_ms,
        }))
}

pub async fn mark_tail_settled(
    db: &LocalDb,
    issue_id: &str,
    generation: i64,
) -> cairn_core_base::storage::DbResult<bool> {
    super::mark_tail_settled(db, issue_id, generation).await
}

pub async fn mark_teardown_settled(
    db: &LocalDb,
    issue_id: &str,
    generation: i64,
) -> cairn_core_base::storage::DbResult<bool> {
    super::mark_teardown_settled(db, issue_id, generation).await
}

pub async fn mark_scratch_settled(
    db: &LocalDb,
    issue_id: &str,
    generation: i64,
) -> cairn_core_base::storage::DbResult<bool> {
    super::mark_scratch_settled(db, issue_id, generation).await
}
