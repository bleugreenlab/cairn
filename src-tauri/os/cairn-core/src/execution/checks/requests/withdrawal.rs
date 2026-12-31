use super::*;

const ENDED_TASK_CANCEL: &str = "ended task: ";
pub(super) const SUPERSEDED_HEAD_CANCEL: &str = "superseded head: ";
const BATCHED_CANCEL: &str = "batched merge: ";

// WHY: Recipe nodes such as reviewers have a parent job too, and tasks filed since delegation moved
// into the execution graph carry a `delegated-` node id, so neither column alone names a task.
const REQUESTER_IS_ENDED_TASK: &str = "EXISTS (SELECT 1 FROM jobs task
    WHERE task.id=check_requests.requester_job_id AND task.parent_job_id IS NOT NULL
      AND (task.recipe_node_id IS NULL OR task.recipe_node_id LIKE 'delegated-%')
      AND task.status IN ('complete','failed','cancelled'))";

pub(super) fn reason(by: &str) -> Option<String> {
    by.strip_prefix(ENDED_TASK_CANCEL)
        .or_else(|| by.strip_prefix(SUPERSEDED_HEAD_CANCEL))
        .or_else(|| by.strip_prefix(BATCHED_CANCEL))
        .map(|cause| format!("cancelled: {cause}; no machine had taken it, so no verdict"))
}

pub(super) async fn mark_unplaced(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    by: &str,
    cause: CancelCause,
    guard: &'static str,
) -> Result<bool, String> {
    let durable_db = orch.db.local.clone();
    let request_db = request_db(orch, &row.project_id).await?;
    let (row, by) = (row.clone(), by.to_string());
    let row_id = row.id.clone();
    orch.fleet
        .withdraw_queued_check_request(&row_id, cause, true, async move {
            mark(&durable_db, &request_db, &row, &by, guard).await
        })
        .await
}

async fn mark(
    durable_db: &LocalDb,
    request_db: &LocalDb,
    row: &CheckRequestRow,
    by: &str,
    guard: &'static str,
) -> Result<bool, String> {
    if request_has_durable_grant(durable_db, &row.id).await? {
        return Ok(false);
    }
    let (id, by, requester) = (row.id.clone(), by.to_string(), row.requester_job_id.clone());
    request_db
        .write(move |conn| {
            let (id, by, requester) = (id.clone(), by.clone(), requester.clone());
            Box::pin(async move {
                let marked = cairn_db::storage::check_request_writes::check_request_change_conn(
                    conn,
                    format!(
                        "UPDATE check_requests SET cancel_requested_by=?2,open_key=NULL,
                            target_resolution=NULL,updated_ms=?3
                          WHERE id=?1 AND ({WITHDRAWAL_ELIGIBLE}) AND {guard}"
                    ),
                    cairn_db::turso::params![id.as_str(), by.as_str(), now_ms()],
                )
                .await?;
                if let (true, Some(job)) = (marked > 0, requester.as_deref()) {
                    let _ = cairn_db::stored_status::jobs::add_open_check_requests(conn, job, -1)
                        .await?;
                }
                Ok(marked > 0)
            })
        })
        .await
        .map_err(|error| error.to_string())
}

async fn withdraw(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    by: &str,
    cause: CancelCause,
    guard: &'static str,
) -> Result<bool, String> {
    if !mark_unplaced(orch, row, by, cause.clone(), guard).await? {
        return Ok(false);
    }
    if let Some(stop) = request_placement_stop(&row.id) {
        stop.stop_because(cause);
    }
    if let Some(marked) = load_request_by_id(db, &row.id).await? {
        settle_row(orch, db, &marked, cancelled_answer(&marked, by)).await;
    }
    Ok(true)
}

// WHY: Open requests are indexed by project and state; reading them without the project scans every
// request ever filed each time a job ends.
async fn unplaced_requests_of_ended_tasks(
    db: &LocalDb,
) -> cairn_core_base::storage::DbResult<Vec<CheckRequestRow>> {
    let projects = db
        .query_all("SELECT id FROM projects", (), |row| row.text(0))
        .await?;
    let mut requests = Vec::new();
    for project in projects {
        requests.extend(
            db.query_all(
                format!(
                    "SELECT {ROW_COLUMNS} FROM check_requests
                      WHERE project_id=?1 AND ({WITHDRAWAL_ELIGIBLE})
                        AND COALESCE(driven_by,?2)=?2 AND {REQUESTER_IS_ENDED_TASK}"
                ),
                (project, this_runner()),
                CheckRequestRow::from_row,
            )
            .await?,
        );
    }
    Ok(requests)
}

#[doc(hidden)]
pub async fn withdraw_requests_of_ended_tasks(orch: &Orchestrator) -> usize {
    let mut withdrawn = 0;
    for db in orch.db.all_dbs().await {
        let rows = match unplaced_requests_of_ended_tasks(&db).await {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("check requests of ended tasks could not be read: {error}");
                continue;
            }
        };
        for row in rows {
            match withdraw_ended_task_request(orch, &db, &row).await {
                Ok(true) => withdrawn += 1,
                Ok(false) => {}
                Err(error) => log::warn!(
                    "check request {} of an ended task was not withdrawn: {error}",
                    row.id
                ),
            }
        }
    }
    withdrawn
}

async fn withdraw_ended_task_request(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
) -> Result<bool, String> {
    if delivery::awaited_by_another_job(orch, db, row).await? {
        return Ok(false);
    }
    let Some(status) = db
        .query_opt_text(
            "SELECT status FROM jobs WHERE id=?1",
            (row.requester_job_id.clone(),),
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(false);
    };
    let by = format!(
        "{ENDED_TASK_CANCEL}requester task job {} settled as {status}",
        row.requester_ref
    );
    withdraw_unheard(
        orch,
        db,
        row,
        &by,
        CancelCause::JobStopped,
        REQUESTER_IS_ENDED_TASK,
    )
    .await
}

// WHY: Settling announces to every armed wake, and a requester that has finished must not be resumed
// to hear that its own request was withdrawn.
async fn withdraw_unheard(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    by: &str,
    cause: CancelCause,
    guard: &'static str,
) -> Result<bool, String> {
    delivery::retire_requester_wake(orch, db, row).await;
    let withdrawn = withdraw(orch, db, row, by, cause, guard).await;
    if !matches!(withdrawn, Ok(true))
        && load_request_by_id(db, &row.id)
            .await?
            .is_some_and(|row| row.is_open() && row.cancel_requested_by.is_none())
    {
        delivery::restore_requester_wake(orch, db, row).await;
    }
    withdrawn
}

pub async fn withdraw_unplaced_own_requests(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) -> Result<usize, String> {
    let rows = db
        .query_all(
            format!(
                "SELECT {ROW_COLUMNS} FROM check_requests
                  WHERE requester_job_id=?1 AND subject_job_id=?1
                    AND ({WITHDRAWAL_ELIGIBLE}) AND COALESCE(driven_by,?2)=?2
                  ORDER BY accepted_at_ms,id"
            ),
            (job_id.to_string(), this_runner()),
            CheckRequestRow::from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    let by = format!("{BATCHED_CANCEL}its pull request joined a merge batch");
    let mut withdrawn = 0;
    for row in rows {
        if delivery::awaited_by_another_job(orch, db, &row).await? {
            continue;
        }
        if withdraw_unheard(orch, db, &row, &by, CancelCause::Superseded, "1=1").await? {
            withdrawn += 1;
        }
    }
    Ok(withdrawn)
}

// WHY: An advance can install its head and sweep, or not yet have swept, while a request that read
// the old head has still to record it. Asking again once the commit is recorded needs no ordering
// between the two.
pub(crate) async fn withdrawn_since_capture(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    request_id: &str,
) -> Result<bool, String> {
    withdraw_superseded(orch, db, job_id, Some(request_id)).await;
    Ok(load_request_by_id(db, request_id)
        .await?
        .is_none_or(|row| !row.is_open() || row.cancel_requested_by.is_some()))
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
#[derive(Clone)]
pub struct BranchRacePause {
    pub reached: Arc<tokio::sync::Semaphore>,
    pub resume: Arc<tokio::sync::Semaphore>,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub static BRANCH_RACE_PAUSES: LazyLock<
    Mutex<HashMap<(std::path::PathBuf, &'static str), BranchRacePause>>,
> = LazyLock::new(Default::default);

#[cfg(any(test, feature = "test-utils"))]
pub(crate) async fn pause_branch_race(orch: &Orchestrator, point: &'static str) {
    let pause = BRANCH_RACE_PAUSES
        .lock()
        .unwrap()
        .get(&(orch.config_dir.clone(), point))
        .cloned();
    if let Some(pause) = pause {
        pause.reached.add_permits(1);
        pause
            .resume
            .acquire()
            .await
            .expect("branch race pause remains open")
            .forget();
    }
}

pub(crate) async fn withdraw_superseded_own_head_requests(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) {
    #[cfg(any(test, feature = "test-utils"))]
    pause_branch_race(orch, "sweep").await;
    withdraw_superseded(orch, db, job_id, None).await;
}

async fn withdraw_superseded(orch: &Orchestrator, db: &LocalDb, job_id: &str, only: Option<&str>) {
    let (rows, by) = superseded_requests(orch, db, job_id, only).await;
    for row in rows {
        if let Err(error) = withdraw(orch, db, &row, &by, CancelCause::Superseded, "1=1").await {
            log::warn!(
                "superseded check request {} was not withdrawn: {error}",
                row.id
            );
        }
    }
}

// WHY: The caller holds the fleet's adoption gate and has not queued this request yet, so there is
// no queue entry to withdraw; taking the gate again through `mark_unplaced` would deadlock. The
// refused dispatch returns to the driver, which settles the row.
pub(crate) async fn mark_superseded_at_dispatch(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
) -> Result<(), String> {
    #[cfg(any(test, feature = "test-utils"))]
    pause_branch_race(orch, "admitted").await;
    let Some(job_id) = load_request_by_id(db, request_id)
        .await?
        .and_then(|row| row.requester_job_id)
    else {
        return Ok(());
    };
    let (rows, by) = superseded_requests(orch, db, &job_id, Some(request_id)).await;
    for row in rows {
        mark(&orch.db.local, db, &row, &by, "1=1").await?;
    }
    Ok(())
}

async fn superseded_requests(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    only: Option<&str>,
) -> (Vec<CheckRequestRow>, String) {
    // WHY: A row with no commit yet captures the head as it stands when it is prepared, and that
    // capture can itself carry the branch, so only a captured commit can be superseded.
    let rows = db
        .query_all(
            format!(
                "SELECT {ROW_COLUMNS} FROM check_requests
                  WHERE requester_job_id=?1 AND subject_job_id=?1 AND commit_sha IS NOT NULL
                    AND ((revision_spec IS NULL AND filing_sha IS NOT NULL) OR filed_at_own_head=1)
                    AND ({WITHDRAWAL_ELIGIBLE}) AND COALESCE(driven_by,?2)=?2
                  ORDER BY accepted_at_ms,id"
            ),
            (job_id.to_string(), this_runner()),
            CheckRequestRow::from_row,
        )
        .await;
    let rows: Vec<_> = match rows {
        Ok(rows) => rows
            .into_iter()
            .filter(|row| only.is_none_or(|id| row.id == id))
            .collect(),
        Err(error) => {
            log::warn!("superseded check requests of {job_id} could not be read: {error}");
            return Default::default();
        }
    };
    if rows.is_empty() {
        return Default::default();
    }
    // WHY: The head is read after the rows. Each row's commit was the head when it was captured, so
    // a head read later is that commit or one after it; one read earlier could predate the request.
    let lineage = match BranchLineage::read(orch, db, job_id).await {
        Ok(lineage) => lineage,
        Err(error) => {
            log::warn!("superseded check requests of {job_id} were kept: {error}");
            return Default::default();
        }
    };
    let by = format!(
        "{SUPERSEDED_HEAD_CANCEL}the branch head it was filed for advanced to {}",
        &lineage.head[..lineage.head.len().min(12)]
    );
    let mut superseded = Vec::new();
    for row in rows {
        let Some(commit) = row.commit_sha.as_deref() else {
            continue;
        };
        if commit == lineage.head
            || delivery::requester_parked(orch, &row).await
            || (row.revision_spec.is_some() && lineage.base_contains(commit).await)
            || !lineage.superseded(commit).await
        {
            continue;
        }
        superseded.push(row);
    }
    (superseded, by)
}

const LINEAGE_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Clone)]
struct BranchLineage {
    config: Option<Arc<cairn_core_base::project_source_context::ProjectSourceContext>>,
    jj: cairn_core_base::jj::JjEnv,
    store: std::path::PathBuf,
    head: String,
    base: String,
}

impl BranchLineage {
    async fn read(orch: &Orchestrator, db: &LocalDb, job_id: &str) -> Result<Self, String> {
        let coords = crate::execution::checks_turn_end::resolve_job_coords(db, job_id)
            .await?
            .ok_or("the job has no branch")?;
        let base_branch = coords.base_branch.ok_or("the job has no base branch")?;
        let store = cairn_core_base::jj::project_store_dir(
            &orch.config_dir,
            std::path::Path::new(&coords.repository_path),
        );
        let head = crate::execution::cache::resolve_job_logical_head(orch, job_id)
            .await
            .map_err(|error| error.to_string())?;
        let base = cairn_vcs::resolve_coordinate(&store, &base_branch)
            .await
            .map_err(|error| error.to_string())?;
        let config = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            db,
            &orch.config_dir,
            &coords.project_id,
        )
        .await
        .map_err(|error| {
            log::warn!("check requests of {job_id} are judged with no regenerated paths: {error}")
        })
        .ok();
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir)
            .with_operation_budget(LINEAGE_BUDGET);
        Ok(Self {
            config: config.map(Arc::new),
            jj,
            store,
            head,
            base,
        })
    }

    // WHY: Naming the base from a branch with no commits of its own also marks the request as filed
    // at the filer's head, so only ancestry tells a base comparison from an own-head check.
    async fn base_contains(&self, commit: &str) -> bool {
        cairn_vcs::merge_base(&self.store, commit, &self.base)
            .await
            .map_or(true, |fork| fork.base == commit)
    }

    // WHY: A sweep can run late, after further advances, so which advance started it says nothing
    // about this commit; only the content does. Cairn itself rewrites the paths the base declares
    // under `landing.regenerate`, during a carry or in a commit after it, so a difference there is
    // not the filer's edit.
    async fn superseded(&self, commit: &str) -> bool {
        let (lineage, commit) = (self.clone(), commit.to_string());
        let judged = tokio::time::timeout(
            LINEAGE_BUDGET,
            tokio::task::spawn_blocking(move || lineage.edited_since(&commit)),
        )
        .await;
        match judged {
            Ok(Ok(Ok(superseded))) => superseded,
            unread => {
                log::warn!("a check request's commit was not compared with its branch: {unread:?}");
                false
            }
        }
    }

    // WHY: Comparing patch text instead of merged trees cannot tell two edits apart when their
    // context is identical.
    fn edited_since(&self, commit: &str) -> Result<bool, String> {
        use cairn_vcs::jj::MergeTree;
        let git = cairn_vcs::jj::StoreGit::of(&self.store)?;
        let fork = |tip: &str| {
            git.merge_base(tip, &self.base)?
                .ok_or_else(|| format!("{tip} shares no history with {}", self.base))
        };
        let (from, onto) = (fork(commit)?, fork(&self.head)?);
        let (carried, mut differing) = match git.merge_tree(&from, commit, &onto)? {
            MergeTree::Clean { tree } => (tree, Vec::new()),
            MergeTree::Conflicted { tree, paths } => (tree, paths),
        };
        differing.extend(git.changed_paths(&carried, &self.head)?);
        if differing.is_empty() {
            return Ok(false);
        }
        let Some(config) = &self.config else {
            return Ok(true);
        };
        let regenerated = crate::orchestrator::base_advance::preparation::regenerate_rules_at(
            config,
            &self.jj,
            &self.store,
            &onto,
        );
        Ok(differing.iter().any(|path| !regenerated.covers(path)))
    }
}
