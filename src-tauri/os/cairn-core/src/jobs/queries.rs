//! Database query helpers for jobs and execution snapshots.

pub use cairn_db::lineage::home_uri_for_job;
pub use cairn_db::lineage::home_uri_for_job_conn;

use std::collections::HashMap;

use crate::db_records::{db_job_from_row, DbJob, JOB_COLUMNS};
use crate::error::CairnError;
use crate::models::{ExecutionSnapshot, Job, RecipeNode, RecipeSnapshot, Turn};
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::turso::{params, Value};
use serde::Serialize;

#[derive(Debug, Clone)]
pub struct ImplementationInfo {
    pub job_id: String,
    pub branch: String,
    pub project_id: String,
}

impl NodeStatusIndicator {
    pub fn job_id(&self) -> &str {
        &self.job_id
    }
    pub fn activity(&self) -> NodeActivity {
        self.activity
    }
}

pub(crate) async fn active_agent_job_ids_for_issue(
    db: &LocalDb,
    issue_id: &str,
) -> Result<Vec<String>, CairnError> {
    let issue_id = issue_id.to_string();
    db.query_all(
        "SELECT DISTINCT j.id
         FROM jobs j
         JOIN runs r ON r.job_id = j.id
         WHERE j.issue_id = ?1
           AND r.status IN ('starting', 'live')
         ORDER BY j.id",
        params![issue_id.as_str()],
        |row| row.text(0),
    )
    .await
    .map_err(Into::into)
}

pub async fn load_execution_snapshot(
    db: &LocalDb,
    execution_id: &str,
) -> Result<ExecutionSnapshot, CairnError> {
    let execution_id = execution_id.to_string();
    let snapshot_json = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT snapshot FROM executions WHERE id = ?1",
                        params![execution_id.as_str()],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| row.opt_text(0))
                    .transpose()?
                    .flatten()
                    .ok_or_else(|| DbError::Row("Execution has no snapshot".to_string()))
            })
        })
        .await
        .map_err(|error| match error {
            DbError::Row(_) => CairnError::NotFound {
                entity: "execution",
                id: execution_id,
            },
            other => other.into(),
        })?;

    Ok(serde_json::from_str(&snapshot_json)?)
}

fn find_node_in_snapshot<'a>(
    snapshot: &'a ExecutionSnapshot,
    node_id: &str,
) -> Option<&'a RecipeNode> {
    snapshot.recipe.nodes.iter().find(|node| node.id == node_id)
}

pub async fn get_node_name_from_execution(
    db: &LocalDb,
    execution_id: &str,
    node_id: &str,
) -> Option<String> {
    let snapshot = load_execution_snapshot(db, execution_id).await.ok()?;
    find_node_in_snapshot(&snapshot, node_id).map(|node| node.name.clone())
}

/// The newest run belonging to a job, which is the identity its worktree fence is
/// resolved through.
///
/// A surface a *user* opens on a job — a terminal from the `+` menu, a REPL from
/// the same menu — arrives with no run context, but it is still that job's agent
/// the process is opened for and still that agent's fence that should govern it.
/// Answering "no run identity" there means no policy is built and the process
/// spawns unconfined, so the identity is read from the job instead of from the
/// caller. Owner-agnostic: it keys on the job alone, so a thread session resolves
/// exactly as an issue node does.
pub async fn latest_run_id_for_job(db: &LocalDb, job_id: &str) -> Option<String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                    cairn_db::turso::params![job_id.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.text(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
    .ok()
    .flatten()
}

/// What a job that has not started yet is waiting on.
pub enum PendingDispatch<'a> {
    /// A task its parent spawned (`jobs.parent_tool_use_id` is set). It
    /// launches on its own once prepared; nothing has to settle first.
    Delegated,
    /// A recipe child that dispatches when its parent node settles.
    AfterParent(&'a str),
    /// A recipe node that dispatches when its recipe dependencies settle.
    AfterRecipe,
}

pub fn pending_dispatch_description(pending: PendingDispatch<'_>) -> String {
    match pending {
        PendingDispatch::Delegated => "starting: spawned by its parent and preparing to launch; it starts on its own, nothing to wait for".to_string(),
        PendingDispatch::AfterParent(parent) => {
            format!("pending, not started; dispatches when `{parent}` settles")
        }
        PendingDispatch::AfterRecipe => {
            "pending, not started; dispatches when its recipe dependencies settle".to_string()
        }
    }
}

/// A job claimed `running` before its first run exists is setting itself up;
/// without this line its read shows a bare running icon and looks hung.
pub const PREPARING_DESCRIPTION: &str =
    "preparing: claimed and setting up its branch and worktree; no run yet.";

/// Whether a job with no run is a launch claim a predecessor host made: it
/// reads `running` and was claimed before this host booted. A claim from this
/// boot is a launch this host may still be preparing. A predecessor's can
/// never produce a run, because the process that would have launched it is
/// gone, so it is not active work, whatever its status says.
pub fn claim_predates_boot(status: &str, started_at: Option<i64>, boot_at: i64) -> bool {
    status == "running" && started_at.is_some_and(|claimed| claimed < boot_at)
}

/// What a predecessor's never-launched claim ([`claim_predates_boot`]) is, and
/// the way out. Boot reconciliation returns such a claim to pending and
/// advances its execution before agents can act, so a reader only meets one
/// that recovery could not repair.
pub const NEVER_LAUNCHED_DESCRIPTION: &str = "not launched: claimed to start before Cairn last restarted, and the restart cut its launch before any run existed. Startup recovery returns such a claim to pending and starts it; if it still reads this way, file a new execution on the issue to supersede it.";

fn address_root_predicate(alias: &str) -> String {
    format!("({alias}.parent_job_id IS NULL OR {alias}.agent_config_id = 'workflow')")
}

/// Resolve the job a node coordinate addresses — the inverse of
/// [`home_uri_for_job_conn`], and owner-aware in exactly the same way.
///
/// `task_name: None` names the node (or thread session) itself; `Some` names a
/// sub-agent task beneath it. `(0, 0, name)` is the reserved thread coordinate
/// that [`cairn_uri::NodeAddress`] defines; every other coordinate names
/// an execution node under an issue.
///
/// This is the ONE place the two ownerships are told apart when resolving, so a
/// thread's terminals, browsers, tasks, and collections resolve through the same
/// call an issue node's do. Four near-identical issue-shaped copies of this
/// query previously lived beside the surfaces that needed them, which is why
/// terminals and browsers could not be addressed from a thread at all: their
/// resolvers had no arm for an owner without an issue.
///
/// Read-only by construction. Resolving a thread that has never run returns
/// `Ok(None)` rather than minting a session; only a write may do that.
pub async fn job_id_for_node_coordinate_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> Result<Option<String>, DbError> {
    // A task path names its first generation beneath the root, then each
    // later generation beneath the one before (`cairn_uri::TASK_PATH_SEPARATOR`).
    let mut generations = task_name.map(cairn_uri::task_path_segments);
    let task_name = generations.as_mut().and_then(Iterator::next);
    let later: Vec<&str> = generations.into_iter().flatten().collect();
    if let cairn_uri::NodeAddress::Thread { home } =
        cairn_uri::NodeAddress::new(number, exec_seq, node_id)
    {
        return match task_name {
            None => crate::threads::session_job_id_by_home_conn(conn, project_key, &home).await,
            Some(task) => {
                let first =
                    crate::threads::task_job_id_by_home_conn(conn, project_key, &home, task)
                        .await?;
                descend_task_path(conn, first, &later).await
            }
        };
    }

    let key = cairn_uri::canonical_project(project_key);
    let node_root = address_root_predicate("j");
    let task_root = address_root_predicate("parent");
    let mut rows = match task_name {
        None => {
            conn.query(
                &format!(
                    "SELECT j.id
                 FROM jobs j
                 JOIN issues i ON j.issue_id = i.id
                 JOIN projects p ON i.project_id = p.id
                 JOIN executions e ON j.execution_id = e.id
                 WHERE p.key = ?1 AND i.number = ?2 AND e.seq = ?3
                   -- Top-level nodes have no parent; a workflow is a child job
                   -- (for the delegation tree) yet is addressable as a node by
                   -- its segment, so its own sub-resources resolve.
                   AND {node_root}
                   AND j.uri_segment = ?4
                 LIMIT 1"
                ),
                params![key.as_str(), number, exec_seq, node_id],
            )
            .await?
        }
        Some(task) => {
            conn.query(
                &format!(
                    "SELECT child.id
                 FROM jobs parent
                 JOIN jobs child ON child.parent_job_id = parent.id
                 JOIN issues i ON parent.issue_id = i.id
                 JOIN projects p ON i.project_id = p.id
                 JOIN executions e ON parent.execution_id = e.id
                 WHERE p.key = ?1 AND i.number = ?2 AND e.seq = ?3
                   AND {task_root} AND parent.uri_segment = ?4
                   AND child.uri_segment = ?5
                 LIMIT 1"
                ),
                params![key.as_str(), number, exec_seq, node_id, task],
            )
            .await?
        }
    };
    let first = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    descend_task_path(conn, first, &later).await
}

/// Follow a task path's later generations down from the job its first names:
/// each is the child of the one before with that segment, the scope a task's
/// segment is unique in.
async fn descend_task_path(
    conn: &cairn_db::storage::TrackedConnection,
    mut job_id: Option<String>,
    later: &[&str],
) -> Result<Option<String>, DbError> {
    for segment in later {
        let Some(parent) = job_id else {
            return Ok(None);
        };
        let mut rows = conn
            .query(
                "SELECT id FROM jobs WHERE parent_job_id = ?1 AND uri_segment = ?2 LIMIT 1",
                params![parent.as_str(), *segment],
            )
            .await?;
        job_id = rows.next().await?.map(|row| row.text(0)).transpose()?;
    }
    Ok(job_id)
}

/// [`job_id_for_node_coordinate_conn`] against a routed database.
pub async fn job_id_for_node_coordinate(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> Result<Option<String>, DbError> {
    let (project_key, node_id) = (project_key.to_string(), node_id.to_string());
    let task_name = task_name.map(str::to_string);
    db.read(move |conn| {
        let (project_key, node_id) = (project_key.clone(), node_id.clone());
        let task_name = task_name.clone();
        Box::pin(async move {
            job_id_for_node_coordinate_conn(
                conn,
                &project_key,
                number,
                exec_seq,
                &node_id,
                task_name.as_deref(),
            )
            .await
        })
    })
    .await
}

/// The tabs a job's view offers, and the one it opens on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobTabs {
    available_tabs: Vec<String>,
    initial_tab: String,
}

impl JobTabs {
    /// The tab rule. An artifact that feeds a single downstream action is
    /// surfaced on that action's node rather than here, so such a job shows
    /// chat alone, as does a job with no artifact. A running job opens on chat;
    /// a settled one opens on its artifact when it shows one.
    fn for_job(status: &str, has_artifact: bool, has_downstream_action: bool) -> Self {
        let available_tabs = if has_downstream_action || !has_artifact {
            vec!["chat".to_string()]
        } else {
            vec!["chat".to_string(), "artifact".to_string()]
        };
        let initial_tab = if status != "running" && available_tabs.len() > 1 {
            "artifact"
        } else {
            "chat"
        };
        Self {
            available_tabs,
            initial_tab: initial_tab.to_string(),
        }
    }
}

/// What a job's DTO carries beyond its own row: its tabs and its execution's
/// seq.
struct JobView {
    tabs: JobTabs,
    exec_seq: Option<i32>,
}

/// Every fact the tab rule and the exec seq need for `n` jobs, in one
/// statement.
///
/// It must never select `executions.snapshot`. A snapshot runs to hundreds of
/// kilobytes, and reading it on every job of an issue cost seconds per job
/// under load (cairn/5206); only the jobs with an artifact consult the recipe
/// graph, through [`recipe_graphs_sql`].
fn job_view_rows_sql(n: usize) -> String {
    format!(
        "SELECT j.id, j.status, j.recipe_node_id, j.execution_id, e.seq,
                CASE WHEN EXISTS (SELECT 1 FROM artifacts a WHERE a.job_id = j.id)
                     THEN 1 ELSE 0 END
           FROM jobs j
           LEFT JOIN executions e ON e.id = j.execution_id
          WHERE j.id IN ({})",
        placeholders(n)
    )
}

/// The recipe graph of `n` executions, extracted in SQL. The graph averages a
/// few kilobytes of a snapshot that averages well over a hundred, so the rest
/// of the snapshot is neither returned nor parsed.
fn recipe_graphs_sql(n: usize) -> String {
    format!(
        "SELECT id, json_extract(snapshot, '$.recipe')
           FROM executions
          WHERE id IN ({}) AND snapshot IS NOT NULL",
        placeholders(n)
    )
}

struct JobViewRow {
    id: String,
    status: String,
    recipe_node_id: Option<String>,
    execution_id: Option<String>,
    exec_seq: Option<i32>,
    has_artifact: bool,
}

/// The tabs and exec seq of each of `job_ids` that exists, in a fixed number
/// of statements however many jobs an issue has: one per [`IN_LIST_CHUNK`]
/// jobs, then one recipe-graph read per execution that one of them needs.
async fn job_views_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_ids: &[String],
) -> Result<HashMap<String, JobView>, DbError> {
    let mut job_rows = Vec::with_capacity(job_ids.len());
    for chunk in job_ids.chunks(IN_LIST_CHUNK) {
        let mut rows = conn
            .query(&job_view_rows_sql(chunk.len()), bound_text(chunk))
            .await?;
        while let Some(row) = rows.next().await? {
            job_rows.push(JobViewRow {
                id: row.text(0)?,
                status: row.text(1)?,
                recipe_node_id: row.opt_text(2)?,
                execution_id: row.opt_text(3)?,
                exec_seq: row.opt_i64(4)?.map(|seq| seq as i32),
                has_artifact: row.i64(5)? != 0,
            });
        }
    }

    // Only a job with an artifact can have that artifact surfaced on a
    // downstream action, so only its execution's graph is read, once however
    // many of the execution's jobs need it.
    let mut graph_execution_ids: Vec<String> = job_rows
        .iter()
        .filter(|row| row.has_artifact && row.recipe_node_id.is_some())
        .filter_map(|row| row.execution_id.clone())
        .collect();
    graph_execution_ids.sort();
    graph_execution_ids.dedup();
    let mut graphs = HashMap::<String, RecipeSnapshot>::new();
    for chunk in graph_execution_ids.chunks(IN_LIST_CHUNK) {
        let mut rows = conn
            .query(&recipe_graphs_sql(chunk.len()), bound_text(chunk))
            .await?;
        while let Some(row) = rows.next().await? {
            let execution_id = row.text(0)?;
            // A graph that does not parse reads as feeding no action, so the
            // job keeps its own artifact tab.
            if let Some(graph) = row
                .opt_text(1)?
                .and_then(|json| serde_json::from_str::<RecipeSnapshot>(&json).ok())
            {
                graphs.insert(execution_id, graph);
            }
        }
    }

    Ok(job_rows
        .into_iter()
        .map(|row| {
            let graph = row.execution_id.as_ref().and_then(|id| graphs.get(id));
            let has_downstream_action = match (row.recipe_node_id.as_deref(), graph) {
                (Some(node_id), Some(graph)) if row.has_artifact => {
                    has_single_downstream_action(graph, node_id)
                }
                _ => false,
            };
            let view = JobView {
                tabs: JobTabs::for_job(&row.status, row.has_artifact, has_downstream_action),
                exec_seq: row.exec_seq,
            };
            (row.id, view)
        })
        .collect())
}

fn bound_text(values: &[String]) -> Vec<Value> {
    values
        .iter()
        .map(|value| Value::Text(value.clone()))
        .collect()
}

async fn job_views(
    db: &LocalDb,
    job_ids: &[String],
) -> Result<HashMap<String, JobView>, CairnError> {
    let job_ids = job_ids.to_vec();
    db.read(|conn| {
        let job_ids = job_ids.clone();
        Box::pin(async move { job_views_conn(conn, &job_ids).await })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn compute_tabs_for_jobs(
    db: &LocalDb,
    job_ids: &[String],
) -> Result<HashMap<String, JobTabs>, CairnError> {
    Ok(job_views(db, job_ids)
        .await?
        .into_iter()
        .map(|(id, view)| (id, view.tabs))
        .collect())
}

pub async fn get_job(db: &LocalDb, job_id: &str) -> Result<Job, CairnError> {
    let job_id = job_id.to_string();
    let db_job = load_job_by_predicate(db, "id = ?1", &job_id).await?;
    let mut job = Job::try_from(db_job).map_err(CairnError::Internal)?;
    apply_tabs_and_exec_seq(db, &mut job).await?;
    Ok(job)
}

pub async fn list_jobs_for_issue(db: &LocalDb, issue_id: &str) -> Result<Vec<Job>, CairnError> {
    list_jobs_by_predicate(db, "issue_id = ?1", issue_id, "created_at ASC").await
}
pub async fn list_jobs_for_thread(db: &LocalDb, thread_id: &str) -> Result<Vec<Job>, CairnError> {
    list_jobs_by_predicate(db, "thread_id = ?1", thread_id, "created_at DESC").await
}

pub async fn list_child_jobs(
    db: &LocalDb,
    parent_tool_use_id: &str,
) -> Result<Vec<Job>, CairnError> {
    list_jobs_by_predicate(
        db,
        "parent_tool_use_id = ?1",
        parent_tool_use_id,
        "task_index ASC",
    )
    .await
}

pub async fn list_child_jobs_by_parent(
    db: &LocalDb,
    parent_job_id: &str,
) -> Result<Vec<Job>, CairnError> {
    list_jobs_by_predicate(
        db,
        "parent_job_id = ?1",
        parent_job_id,
        "task_index ASC, created_at ASC",
    )
    .await
}

pub async fn list_jobs_for_execution(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Vec<Job>, CairnError> {
    list_jobs_by_predicate(db, "execution_id = ?1", execution_id, "created_at ASC").await
}

async fn list_jobs_by_predicate(
    db: &LocalDb,
    predicate: &str,
    value: &str,
    order_by: &str,
) -> Result<Vec<Job>, CairnError> {
    let value = value.to_string();
    let sql = format!("SELECT {JOB_COLUMNS} FROM jobs WHERE {predicate} ORDER BY {order_by}");
    let db_jobs = db
        .read(|conn| {
            let value = value.clone();
            let sql = sql.clone();
            Box::pin(async move {
                let mut rows = conn.query(sql.as_str(), params![value.as_str()]).await?;
                let mut jobs = Vec::new();
                while let Some(row) = rows.next().await? {
                    jobs.push(db_job_from_row(&row)?);
                }
                Ok(jobs)
            })
        })
        .await?;

    let ids: Vec<String> = db_jobs.iter().map(|job| job.id.clone()).collect();
    let mut views = job_views(db, &ids).await?;

    db_jobs
        .into_iter()
        .map(|db_job| {
            let id = db_job.id.clone();
            let mut job = Job::try_from(db_job).map_err(CairnError::Internal)?;
            if let Some(view) = views.remove(&id) {
                apply_view(&mut job, view);
            }
            Ok(job)
        })
        .collect()
}

fn apply_view(job: &mut Job, view: JobView) {
    job.available_tabs = view.tabs.available_tabs;
    job.initial_tab = view.tabs.initial_tab;
    job.exec_seq = view.exec_seq;
}

async fn load_job_by_predicate(
    db: &LocalDb,
    predicate: &str,
    value: &str,
) -> Result<DbJob, CairnError> {
    let value = value.to_string();
    let sql = format!("SELECT {JOB_COLUMNS} FROM jobs WHERE {predicate} LIMIT 1");
    db.query_one(sql, params![value.as_str()], db_job_from_row)
        .await
        .map_err(|error| match error {
            DbError::Row(_) => CairnError::NotFound {
                entity: "job",
                id: value,
            },
            other => other.into(),
        })
}

async fn apply_tabs_and_exec_seq(db: &LocalDb, job: &mut Job) -> Result<(), CairnError> {
    if let Some(view) = job_views(db, std::slice::from_ref(&job.id))
        .await?
        .remove(&job.id)
    {
        apply_view(job, view);
    }
    Ok(())
}

// ============================================================================
// Node activity indicators (status-colored node-tab icons / sidebar dots)
// ============================================================================

/// The live activity of a node's agent, independent of `JobStatus`. This is the
/// signal the node-tab bot icon (and reusable status surfaces like sidebar dots)
/// color from: a turn actively running, a turn yielded waiting on the user, or
/// nothing in flight. It is deliberately NOT derived from `job.status` — a
/// `blocked` job means a completed turn awaiting confirm (an artifact gate), not
/// a turn awaiting user input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum NodeActivity {
    /// Node alive but no turn in flight (no head turn, or a terminal head turn).
    Idle,
    /// A turn is actively running (head turn `pending` or `running`).
    Running,
    /// A turn has yielded for the user: a pending `ask_user` prompt or a pending
    /// permission request is outstanding.
    AwaitingInput,
}

/// One job's live activity, keyed by job id so the whole strip (top-level nodes
/// plus task jobs) is computed in a single batched query.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeStatusIndicator {
    job_id: String,
    activity: NodeActivity,
    head_turn: Option<Turn>,
}

/// Pure mapping from the three raw facts to a `NodeActivity`. Awaiting-input is
/// checked first and does NOT require the head turn to be `pending`/`running`:
/// an `ask_user`/permission wait transitions the head turn to `yielded` (see
/// `transitions::turn::yield_turn` and the MCP handlers), so a pending
/// prompt/permission row is the authoritative signal regardless of turn state.
/// This mirrors exactly what the per-node chat surface uses
/// (`get_pending_prompt_for_job` / `get_pending_permission_for_job`).
pub(crate) fn derive_node_activity(
    head_turn_state: Option<&str>,
    has_pending_prompt: bool,
    has_pending_permission: bool,
) -> NodeActivity {
    if has_pending_prompt || has_pending_permission {
        return NodeActivity::AwaitingInput;
    }
    match head_turn_state {
        Some("pending") | Some("running") => NodeActivity::Running,
        _ => NodeActivity::Idle,
    }
}

// Shared SQL facts for batched activity reads. Keep the fallback tied to job
// identity, not the newest execution or maximum sequence across sessions.
pub(crate) const JOB_HEAD_JOIN_SQL: &str = "LEFT JOIN turns ht ON ht.id = COALESCE(
    j.current_turn_id,
    (SELECT t.id FROM turns t WHERE t.job_id = j.id
     ORDER BY t.created_at DESC, t.sequence DESC LIMIT 1)
)";
/// Resolve a job's head across session rotations, preferring its explicit pointer.
pub async fn get_head_turn_for_job(db: &LocalDb, job_id: &str) -> Result<Option<Turn>, DbError> {
    db.query_opt(
        format!(
            "SELECT ht.id, ht.session_id, ht.run_id, ht.job_id, ht.sequence,
                    ht.predecessor_id, ht.state, ht.yield_reason, ht.end_reason,
                    ht.start_reason, ht.created_at, ht.started_at, ht.ended_at, ht.updated_at
             FROM jobs j {JOB_HEAD_JOIN_SQL}
             WHERE j.id = ?1 AND ht.id IS NOT NULL"
        ),
        (job_id.to_string(),),
        crate::turns::queries::turn_from_row,
    )
    .await
}

pub(crate) const JOB_PENDING_PROMPT_SQL: &str = "EXISTS (
    SELECT 1 FROM prompts p WHERE p.turn_id = j.current_turn_id
    AND p.response IS NULL AND p.withdrawn_at IS NULL
)";
pub(crate) const JOB_PENDING_PERMISSION_SQL: &str = "EXISTS (
    SELECT 1 FROM permission_requests pr
    LEFT JOIN runs r ON pr.run_id = r.id
    WHERE COALESCE(pr.job_id, r.job_id) = j.id AND pr.status = 'pending'
)";

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveAgentEntry {
    pub job_id: String,
    pub project_id: String,
    pub project_key: String,
    pub uri: String,
    pub owner_title: String,
    pub issue_id: Option<String>,
    pub issue_number: Option<i32>,
    pub thread_id: Option<String>,
    pub thread_name: Option<String>,
    pub execution_id: Option<String>,
    pub exec_seq: Option<i32>,
    pub node: String,
    pub task: Option<String>,
    pub session_id: Option<String>,
    pub activity: NodeActivity,
}

/// One compact snapshot per runner, one batched statement against the database.
/// All executions participate. No owner-list or per-job transcript reads.
pub async fn live_agent_census(
    dbs: &crate::db::DbState,
) -> Result<Vec<LiveAgentEntry>, CairnError> {
    let mut out = match live_agent_census_db(&dbs.local).await {
        Ok(rows) => {
            dbs.record_navigation_failure("census", None).await;
            rows
        }
        Err(error) => {
            dbs.record_navigation_failure("census", Some(error.to_string()))
                .await;
            Vec::new()
        }
    };
    out.sort_by(|a, b| {
        a.project_id
            .cmp(&b.project_id)
            .then(a.uri.cmp(&b.uri))
            .then(a.job_id.cmp(&b.job_id))
    });
    Ok(out)
}

// Scan durable activity sources once, not once per historical job. Only live
// candidates pay for head resolution and ancestor traversal; ancestors may be
// terminal because their still-live children retain their canonical coordinates.
pub(crate) fn live_agent_census_sql() -> String {
    let ancestor_root = address_root_predicate("ancestor");
    let root = address_root_predicate("root");
    format!(
        "WITH RECURSIVE
        open_prompts AS MATERIALIZED (
            SELECT DISTINCT turn_id FROM prompts
             WHERE response IS NULL AND withdrawn_at IS NULL
        ),
        pending_permissions AS MATERIALIZED (
            SELECT DISTINCT COALESCE(pr.job_id, r.job_id) AS job_id
              FROM permission_requests pr LEFT JOIN runs r ON r.id = pr.run_id
             WHERE pr.status = 'pending'
        ),
        candidate_ids AS (
            SELECT job_id FROM turns WHERE state IN ('pending', 'running')
            UNION
            SELECT ht.job_id FROM open_prompts op JOIN turns ht ON ht.id = op.turn_id
            UNION
            SELECT job_id FROM pending_permissions
        ),
        activity AS MATERIALIZED (
            SELECT j.id, ht.state AS head_state,
                   CASE WHEN j.current_turn_id IN (SELECT turn_id FROM open_prompts) THEN 1 ELSE 0 END AS prompt,
                   CASE WHEN j.id IN (SELECT job_id FROM pending_permissions) THEN 1 ELSE 0 END AS permission,
                   ht.session_id AS head_session
              FROM candidate_ids c JOIN jobs j ON j.id = c.job_id
              {JOB_HEAD_JOIN_SQL}
             WHERE j.status NOT IN ('complete', 'cancelled', 'failed')
               AND COALESCE(j.agent_config_id, '') NOT IN ('service', 'action')
        ),
        homes(id, ancestor_id, path, head_state, prompt, permission, head_session) AS (
            SELECT id, id, '', head_state, prompt, permission, head_session FROM activity
             WHERE head_state IN ('pending', 'running') OR prompt OR permission
            UNION ALL
            SELECT homes.id, ancestor.parent_job_id,
                   '/task/' || ancestor.uri_segment || homes.path,
                   homes.head_state, homes.prompt, homes.permission, homes.head_session
              FROM homes JOIN jobs ancestor ON ancestor.id = homes.ancestor_id
             WHERE NOT COALESCE({ancestor_root}, 0) AND ancestor.uri_segment IS NOT NULL
        )
        SELECT j.id, p.id, p.key, i.id, i.number, t.id, t.name,
               COALESCE(t.name, i.title, j.node_name, j.uri_segment),
               root.execution_id, e.seq, root.uri_segment, homes.path,
               COALESCE(j.current_session_id, homes.head_session),
               homes.head_state, homes.prompt, homes.permission,
               (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
          FROM homes JOIN jobs j ON j.id = homes.id
          JOIN jobs root ON root.id = homes.ancestor_id
          LEFT JOIN issues i ON i.id = COALESCE(j.issue_id, root.issue_id)
          LEFT JOIN threads t ON t.id = COALESCE(j.thread_id, root.thread_id)
          JOIN projects p ON p.id = COALESCE(i.project_id, t.project_id, j.project_id, root.project_id)
          LEFT JOIN executions e ON e.id = root.execution_id
         WHERE {root} AND p.id IN (SELECT value FROM json_each(?1))
         ORDER BY p.id, j.id"
    )
}

async fn live_agent_census_db(db: &LocalDb) -> Result<Vec<LiveAgentEntry>, CairnError> {
    let projects = crate::navigation::project_authority(db).await?;
    let projects =
        serde_json::to_string(&projects).map_err(|e| CairnError::Internal(e.to_string()))?;
    let sql = live_agent_census_sql();
    db.query_all(sql, params![projects.as_str()], move |row| {
        use cairn_uri::{build_job_base_uri, build_thread_task_uri, build_thread_uri};
        let project_key = row.text(2)?;
        let issue_number = row.opt_i64(4)?.map(|n| n as i32);
        let thread_home = match row.opt_text(6)? {
            Some(name) => Some(cairn_db::lineage::thread_home(name, row.opt_text(16)?)),
            None => None,
        };
        let node_segment = row.opt_text(10)?;
        let path = row.text(11)?;
        let exec_seq = row.opt_i64(9)?.map(|n| n as i32);
        let base = if let Some(home) = thread_home.as_ref() {
            if node_segment.as_deref() == Some("thread") {
                Some(build_thread_uri(&project_key, home))
            } else {
                node_segment
                    .as_deref()
                    .map(|seg| build_thread_task_uri(&project_key, home, seg))
            }
        } else {
            match (issue_number, exec_seq, node_segment.as_deref()) {
                (Some(number), Some(seq), Some(seg)) => {
                    Some(build_job_base_uri(&project_key, number, seq, seg, None))
                }
                _ => None,
            }
        };
        let Some(base) = base else {
            return Ok(None);
        };
        Ok(Some(LiveAgentEntry {
            job_id: row.text(0)?,
            project_id: row.text(1)?,
            project_key,
            uri: format!("{base}{path}"),
            owner_title: row.text(7)?,
            issue_id: row.opt_text(3)?,
            issue_number,
            thread_id: row.opt_text(5)?,
            node: thread_home
                .as_ref()
                .map(|home| home.path())
                .or(node_segment)
                .unwrap_or_default(),
            thread_name: thread_home.as_ref().map(|home| home.path()),
            execution_id: row.opt_text(8)?,
            exec_seq,
            task: path.strip_prefix("/task/").map(str::to_string),
            session_id: row.opt_text(12)?,
            activity: derive_node_activity(
                row.opt_text(13)?.as_deref(),
                row.i64(14)? != 0,
                row.i64(15)? != 0,
            ),
        }))
    })
    .await
    .map(|rows| rows.into_iter().flatten().collect())
    .map_err(Into::into)
}

/// Which jobs a batch of live-activity indicators covers.
///
/// Activity is a property of a job's head turn, not of whatever owns the job, so
/// one query answers for either owner and only the scoping predicate differs. A
/// thread's scope deliberately spans every job it owns — its session plus the
/// sub-agent tasks that session spawns — which is exactly the set its pane
/// renders tabs and badges for.
#[derive(Debug, Clone, Copy)]
pub enum NodeStatusScope<'a> {
    Execution(&'a str),
    Thread(&'a str),
}

impl NodeStatusScope<'_> {
    fn predicate(&self) -> &'static str {
        match self {
            Self::Execution(_) => "j.execution_id = ?1",
            Self::Thread(_) => "j.thread_id = ?1",
        }
    }

    fn owner_id(&self) -> &str {
        match self {
            Self::Execution(id) | Self::Thread(id) => id,
        }
    }
}

/// Batched live-activity indicators for every job in one scope (top-level
/// nodes AND task jobs), computed in one query. Reusable for any status surface
/// that needs the running/awaiting-input/idle distinction without a per-node
/// fan-out of `get_head_turn_for_job` + `get_pending_prompt_for_job` +
/// `get_pending_permission_for_job`.
pub async fn node_status_indicators(
    db: &LocalDb,
    scope: NodeStatusScope<'_>,
) -> Result<Vec<NodeStatusIndicator>, CairnError> {
    let owner_id = scope.owner_id().to_string();
    let predicate = scope.predicate();
    db.read(move |conn| {
        let owner_id = owner_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT
                        ht.id, ht.session_id, ht.run_id, ht.job_id, ht.sequence,
                        ht.predecessor_id, ht.state, ht.yield_reason, ht.end_reason,
                        ht.start_reason, ht.created_at, ht.started_at, ht.ended_at, ht.updated_at,
                        j.id,
                        {JOB_PENDING_PROMPT_SQL} AS has_pending_prompt,
                        {JOB_PENDING_PERMISSION_SQL} AS has_pending_permission
                     FROM jobs j
                     {JOB_HEAD_JOIN_SQL}
                     WHERE {predicate}"
                    ),
                    params![owner_id.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                let head_turn = if row.opt_text(0)?.is_some() {
                    Some(crate::turns::queries::turn_from_row(&row)?)
                } else {
                    None
                };
                let job_id = row.text(14)?;
                let has_pending_prompt = row.i64(15)? != 0;
                let has_pending_permission = row.i64(16)? != 0;
                out.push(NodeStatusIndicator {
                    job_id,
                    activity: derive_node_activity(
                        head_turn
                            .as_ref()
                            .map(|turn| turn.state.to_string())
                            .as_deref(),
                        has_pending_prompt,
                        has_pending_permission,
                    ),
                    head_turn,
                });
            }
            Ok::<Vec<NodeStatusIndicator>, DbError>(out)
        })
    })
    .await
    .map_err(CairnError::from)
}

/// One project's thread rows, read from its owning database.
pub async fn thread_status_for_project(
    dbs: &crate::db::DbState,
    project_id: &str,
) -> Result<Vec<ThreadStatusIndicator>, CairnError> {
    let db = crate::execution::routing::owning_db_for_project(dbs, project_id)
        .await
        .map_err(|error| CairnError::Internal(error.to_string()))?;
    thread_status_indicators(&db, &dbs.local, project_id).await
}

/// Every thread row of a project, from stored facts only: the thread list
/// with each one's stored unread count, the live jobs under them
/// (`idx_jobs_sidebar_live`), and the pending tenets and requests. Four
/// indexed reads, plus the request census's thread-URI lookup; none derives
/// a state from turns, prompts, permissions or events.
pub async fn thread_status_indicators(
    db: &LocalDb,
    private_db: &LocalDb,
    project_id: &str,
) -> Result<Vec<ThreadStatusIndicator>, CairnError> {
    let unread = thread_unread_counts(db, project_id).await?;
    let activity = thread_live_activity(db, project_id).await?;
    let pending_tenets = thread_pending_tenet_counts(db, project_id).await?;
    let pending_requests = thread_pending_request_counts(db, private_db, project_id).await?;
    let mut rows: Vec<_> = unread
        .into_iter()
        .map(|(thread_id, unread)| ThreadStatusIndicator {
            activity: activity
                .get(&thread_id)
                .map(|live| live.activity)
                .unwrap_or(NodeActivity::Idle),
            awaiting_question: activity
                .get(&thread_id)
                .is_some_and(ThreadLiveActivity::awaiting_question),
            unread_count: unread.count,
            latest_event_rowid: unread.latest_event_rowid,
            pending_request_count: pending_requests
                .get(&thread_id)
                .copied()
                .unwrap_or_default(),
            pending_tenet_count: pending_tenets.get(&thread_id).copied().unwrap_or_default(),
            thread_id,
        })
        .collect();
    rows.sort_by(|a, b| a.thread_id.cmp(&b.thread_id));
    Ok(rows)
}

/// Request authority stays private even when the threads being projected live
/// in a team replica. Each contribution names its owning thread at filing;
/// count each open card once per owner rather than once per rationale or
/// member identity.
async fn thread_pending_request_counts(
    db: &LocalDb,
    private_db: &LocalDb,
    project_id: &str,
) -> Result<HashMap<String, i64>, CairnError> {
    let pending = private_db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT rr.owner_uri, COUNT(DISTINCT r.cohort_id)
             FROM request_requesters rr JOIN requests r ON r.id=rr.request_id
             JOIN request_cohorts c ON c.id=r.cohort_id
             WHERE rr.active=1 AND r.state='open' AND c.state='open'
             GROUP BY rr.owner_uri",
                        (),
                    )
                    .await?;
                let mut counts = HashMap::new();
                while let Some(row) = rows.next().await? {
                    counts.insert(row.text(0)?, row.i64(1)?);
                }
                Ok(counts)
            })
        })
        .await?;
    let project_id = project_id.to_string();
    db.read(move |conn| {
        let project_id = project_id.clone();
        let pending = pending.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT t.id, p.key, t.name, (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
                   FROM threads t JOIN projects p ON p.id = t.project_id
                 WHERE p.id = ?1", params![project_id.as_str()],
            ).await?;
            let mut counts = HashMap::new();
            while let Some(row) = rows.next().await? {
                let uri = cairn_uri::build_thread_uri(
                    &row.text(1)?,
                    &cairn_db::lineage::thread_home(row.text(2)?, row.opt_text(3)?),
                );
                counts.insert(row.text(0)?, pending.get(&uri).copied().unwrap_or_default());
            }
            Ok(counts)
        })
    })
    .await
    .map_err(CairnError::Storage)
}

/// Everything one thread row shows about itself beyond its name: whether work is
/// happening under it right now, how many of its tenets await the operator's
/// verdict, and how much of its transcript this operator has not seen. They are
/// rendered as mutually exclusive trailing states, but they are computed
/// independently and all travel on one row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadStatusIndicator {
    thread_id: String,
    /// Rolled up across every job the thread owns with
    /// `AwaitingInput > Running > Idle` precedence, so a thread reads as live
    /// while either its own session or a task it delegated is working.
    activity: NodeActivity,
    /// Awaiting input on ordinary questions alone: a job of this thread has an
    /// open question and none has an open permission. A child thread's
    /// questions go to its parent (tenet 1510), so on a child this is waiting
    /// on the parent; a permission prompt is the operator's wherever it is.
    awaiting_question: bool,
    /// Eligible transcript entries after this operator's acknowledged watermark,
    /// saturating at [`UNREAD_COUNT_CAP`] so the query cost never scales with how
    /// long a thread has gone unread. The renderer shows `99+` at the cap.
    unread_count: i64,
    /// The newest eligible rowid `unread_count` was computed against. A client
    /// that decides the operator has read this thread hands this back to
    /// `mark_thread_viewed`, so the marker advances to exactly the position the
    /// count described rather than to whatever is newest when the write lands.
    latest_event_rowid: i64,
    /// This thread's tenets still awaiting the operator's verdict (status
    /// `proposed`). Work filed behind a tenet is held on exactly these, so a
    /// nonzero count is the operator's own blocker and outranks the unread count.
    pending_tenet_count: i64,
    /// Distinct open operator-request cohorts contributed by this thread.
    pending_request_count: i64,
}

/// A job's sidebar activity from its stored rank
/// ([`cairn_db::stored_status::jobs::SIDEBAR_ACTIVITY_RANK_SQL`]).
fn activity_of_rank(rank: i64) -> NodeActivity {
    match rank {
        2 => NodeActivity::AwaitingInput,
        1 => NodeActivity::Running,
        _ => NodeActivity::Idle,
    }
}

/// Each thread's activity, rolled up over its live jobs, with
/// `AwaitingInput > Running > Idle` precedence, so a thread reads as live
/// while its own session or a task it delegated works. A thread with no live
/// job is absent (idle).
fn thread_live_activity_sql() -> String {
    use cairn_db::stored_status::jobs::{SIDEBAR_ACTIVITY_RANK_SQL, SIDEBAR_LIVE_SQL};
    format!(
        "SELECT thread_id, MAX({SIDEBAR_ACTIVITY_RANK_SQL}),
                MAX(CASE WHEN open_questions > 0 THEN 1 ELSE 0 END),
                MAX(CASE WHEN open_permissions > 0 THEN 1 ELSE 0 END)
           FROM jobs INDEXED BY idx_jobs_sidebar_live
          WHERE project_id = ?1 AND thread_id IS NOT NULL AND {SIDEBAR_LIVE_SQL}
          GROUP BY thread_id"
    )
}

/// One thread's live jobs, rolled up: its activity, and which kinds of
/// request hold it waiting.
#[derive(Debug, Clone, Copy)]
struct ThreadLiveActivity {
    activity: NodeActivity,
    open_question: bool,
    open_permission: bool,
}

impl ThreadLiveActivity {
    fn awaiting_question(&self) -> bool {
        self.open_question && !self.open_permission
    }
}

async fn thread_live_activity(
    db: &LocalDb,
    project_id: &str,
) -> Result<HashMap<String, ThreadLiveActivity>, CairnError> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(thread_live_activity_sql(), params![project_id.as_str()])
                .await?;
            let mut by_thread = HashMap::new();
            while let Some(row) = rows.next().await? {
                by_thread.insert(
                    row.text(0)?,
                    ThreadLiveActivity {
                        activity: activity_of_rank(row.i64(1)?),
                        open_question: row.i64(2)? != 0,
                        open_permission: row.i64(3)? != 0,
                    },
                );
            }
            Ok::<_, DbError>(by_thread)
        })
    })
    .await
    .map_err(CairnError::from)
}

// ============================================================================
// Per-thread unread transcript counts
// ============================================================================

/// The most a thread row will ever report. The badge renders exact values through
/// 99 and `99+` at or above this, so counting past it buys nothing and costs a
/// scan proportional to how long the operator ignored the thread. Saturating here
/// is what makes the rollup's cost independent of transcript size.
pub(crate) const UNREAD_COUNT_CAP: i64 = 100;

/// What counts as one unread transcript entry, spelled once.
///
/// A row in `events` is by definition durable — the live `assistant:streaming`
/// placeholder is synthesized from `message_streams` at read time and never
/// stored — so durability needs no clause. What does need saying is that only
/// TOP-LEVEL entries count: a sub-agent's transcript is nested under the tool use
/// that spawned it (`parent_tool_use_id`), and a delegated task producing four
/// hundred events must not read as four hundred things the operator missed in the
/// parent thread. The task's outcome reaches the thread as its own top-level
/// entry when the session records it.
///
/// Bound to the alias `e`, and used for BOTH the count and the watermark that
/// clears it, so "what is unread" and "what marking viewed consumes" cannot drift.
#[cfg(test)]
pub(crate) const UNREAD_EVENT_SHAPE: &str = "e.parent_tool_use_id IS NULL";

/// The one selector behind every thread's unread count.
///
/// A thread's transcript is its reserved session job's, and a job's whole session
/// rotation lineage hangs off `sessions.job_id` — a cold-resume or model switch
/// mints a successor session under the SAME job — so joining through it follows
/// rotation without walking `parent_session_id` by hand. The watermark is a global
/// `events.rowid`, which is also the cursor the transcript delta walks, so the
/// sidebar's notion of "new" and the pane's are the same number.
///
/// # Why both halves walk one session backwards
///
/// Both facts this returns are about the NEWEST end of a transcript, and the only
/// way to reach that end cheaply is to walk the index down from it. Turso does not
/// use a rowid range as an index seek bound, so the obvious spellings — `WHERE
/// e.rowid > watermark ... LIMIT n`, and `MAX(e.rowid)` — both read every entry
/// the session ever recorded and filter afterwards. Measured over 30 threads of
/// 1,000 entries each, that is 69.6 ms for the `MAX` alone; the descending walk
/// below answers the same question in 0.34 ms, and stays there as transcripts grow.
///
/// The ordering has to live inside a per-session correlated subquery. Hoisting it
/// above the `sessions` join makes Turso materialize a sorter over every session's
/// entries (measured: 126 ms), which is worse than what it replaced.
///
/// # Why counting the newest CAP entries is the same answer
///
/// Unread entries are by definition the newest ones — the watermark only ever
/// moves forward — so every entry above it lies within the newest
/// [`UNREAD_COUNT_CAP`] of its session unless there are more than `CAP` of them,
/// in which case the count saturates anyway. Taking the newest `CAP` and counting
/// those above the watermark is therefore identical to counting everything above
/// the watermark and capping, but it reads a bounded number of index entries
/// whether the operator is caught up or a month behind.
///
/// The per-session counts are summed rather than capped individually: the cap
/// belongs to the thread's total, and [`thread_unread_counts`] applies it once.
///
/// Kept as the oracle the stored count (`stored_status::threads`) is tested
/// against; nothing reads it in production.
#[cfg(test)]
pub(crate) fn thread_unread_rows_sql() -> String {
    format!(
        "SELECT
        t.id,
        COALESCE((
            SELECT SUM(per_session.unread) FROM (
                SELECT (
                    SELECT COUNT(*) FROM (
                        SELECT e.rowid AS rowid
                          FROM events e
                         WHERE e.session_id = s.id
                           AND {UNREAD_EVENT_SHAPE}
                         ORDER BY e.rowid DESC
                         LIMIT {UNREAD_COUNT_CAP}
                    ) newest
                     WHERE newest.rowid > COALESCE(rp.acknowledged_event_rowid, 0)
                ) AS unread
                  FROM sessions s
                 WHERE s.job_id = j.id
            ) per_session
        ), 0) AS unread_count,
        COALESCE((
            SELECT MAX(per_session.newest) FROM (
                SELECT (
                    SELECT e.rowid
                      FROM events e
                     WHERE e.session_id = s.id
                       AND {UNREAD_EVENT_SHAPE}
                     ORDER BY e.rowid DESC
                     LIMIT 1
                ) AS newest
                  FROM sessions s
                 WHERE s.job_id = j.id
            ) per_session
        ), COALESCE(rp.acknowledged_event_rowid, 0)) AS latest_event_rowid
   FROM threads t
   LEFT JOIN jobs j ON j.thread_id = t.id AND {session}
   LEFT JOIN thread_read_positions rp ON rp.thread_id = t.id
  WHERE t.project_id = ?1",
        session = crate::threads::SESSION_JOB_SHAPE
    )
}

/// Each thread's stored unread count (`cairn_db::stored_status::threads`)
/// and the rowid it was counted against, which is the newest entry, or the
/// acknowledged position when the thread has none.
const THREAD_UNREAD_STORED_SQL: &str = "SELECT t.id, rp.unread_count,
        MAX(COALESCE(rp.latest_event_rowid, 0), COALESCE(rp.acknowledged_event_rowid, 0))
   FROM threads t
   LEFT JOIN thread_read_positions rp ON rp.thread_id = t.id
  WHERE t.project_id = ?1";

/// One thread's unread facts: how many entries are waiting, and the exact rowid
/// that number was computed against.
///
/// The rowid travels with the count because marking viewed acknowledges it.
/// Without it the client could only say "clear this thread", and the backend
/// would have to re-read its own newest row at command time — which is strictly
/// later than the moment the operator was shown a count, so it would routinely
/// consume entries the client had never been told about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ThreadUnread {
    pub count: i64,
    pub latest_event_rowid: i64,
}

/// Batched, project-scoped unread transcript counts, one entry per thread.
///
/// A thread with no session job, no events, or no read position is present with
/// an explicit zero rather than missing: the caller renders "nothing unread",
/// which is a different statement from "unknown".
pub async fn thread_unread_counts(
    db: &LocalDb,
    project_id: &str,
) -> Result<HashMap<String, ThreadUnread>, CairnError> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(THREAD_UNREAD_STORED_SQL, params![project_id.as_str()])
                .await?;
            let mut by_thread: HashMap<String, ThreadUnread> = HashMap::new();
            while let Some(row) = rows.next().await? {
                let thread_id = row.text(0)?;
                let count = row.opt_i64(1)?.unwrap_or(0);
                let latest_event_rowid = row.opt_i64(2)?.unwrap_or(0);
                // A malformed thread with two session-shaped jobs would produce
                // two rows; the larger of each is the honest answer rather than
                // whichever arrived last.
                //
                // Saturation happens here, once, over the summed per-session
                // counts the statement returns. The SQL's per-session `LIMIT` is
                // what bounds the SCAN; this is what bounds the ANSWER.
                let entry = by_thread.entry(thread_id).or_default();
                entry.count = entry.count.max(count).min(UNREAD_COUNT_CAP);
                entry.latest_event_rowid = entry.latest_event_rowid.max(latest_event_rowid);
            }
            Ok::<HashMap<String, ThreadUnread>, DbError>(by_thread)
        })
    })
    .await
    .map_err(CairnError::from)
}

// ============================================================================
// Per-thread pending tenets
// ============================================================================

/// The one selector behind every thread's pending-tenet count: one grouped read
/// of the project's `proposed` tenets, seeked by project through an index, rather
/// than a lookup per thread row. A project holds tens of tenets, so filtering
/// status after the project seek costs nothing a sidebar can feel.
pub(crate) const THREAD_PENDING_TENETS_SQL: &str = "SELECT tn.proposing_thread_id, COUNT(*)
   FROM tenets tn
  WHERE tn.project_id = ?1 AND tn.status = 'proposed'
  GROUP BY tn.proposing_thread_id";

/// How many proposals each thread in a project has awaiting a verdict. A thread
/// with none is absent from the map; the snapshot reads that as zero.
pub async fn thread_pending_tenet_counts(
    db: &LocalDb,
    project_id: &str,
) -> Result<HashMap<String, i64>, CairnError> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(THREAD_PENDING_TENETS_SQL, params![project_id.as_str()])
                .await?;
            let mut by_thread = HashMap::new();
            while let Some(row) = rows.next().await? {
                by_thread.insert(row.text(0)?, row.i64(1)?);
            }
            Ok::<HashMap<String, i64>, DbError>(by_thread)
        })
    })
    .await
    .map_err(CairnError::from)
}

/// Advance one thread's read watermark to the newest entry the SERVER can see.
///
/// `through_rowid` is the client ACKNOWLEDGING a position it was shown: the
/// `latest_event_rowid` that travelled with the count it acted on. It is not a
/// claim the backend trusts — the statement clamps it to the thread's own newest
/// eligible entry, so it can never address another thread's transcript or a row
/// that does not exist, and the update takes `MAX(existing, acknowledged)`, so a
/// stale or concurrent pane cannot walk the marker backwards.
///
/// It is REQUIRED, deliberately. There is no caller that can truthfully report
/// content viewed without knowing which content it displayed, and letting the
/// backend fall back to "whatever is newest right now" would make consuming
/// unseen entries a representable, accepted state again: re-reading at write time
/// is strictly later than the moment the operator was shown a count, so an entry
/// arriving in between would be swallowed without ever having been offered. A
/// thread with no transcript reports position 0, so every caller has an honest
/// value to pass.
///
/// Returns whether the watermark actually moved, which is what tells the caller a
/// projection refresh is worth emitting.
pub async fn mark_thread_viewed(
    db: &LocalDb,
    thread_id: &str,
    through_rowid: i64,
    now: i64,
) -> Result<bool, CairnError> {
    let thread_id = thread_id.to_string();
    db.write(|conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move {
            let written = cairn_db::stored_status::threads::thread_viewed(
                conn,
                &thread_id,
                through_rowid,
                now,
            )
            .await?;
            Ok::<bool, DbError>(written.changed())
        })
    })
    .await
    .map_err(CairnError::from)
}

// ============================================================================
// Issue-level status indicators (project sidebar status dots)
// ============================================================================

/// Which agent is live on one of an issue's jobs. The consumer renders the
/// agent's icon, so the config id plus the node name is all it needs here.
/// `activity` is this single job's classification (`derive_node_activity`); the
/// issue's rolled-up activity lives on `IssueStatusIndicator`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueAgentRef {
    job_id: String,
    node_name: Option<String>,
    agent_config_id: Option<String>,
    activity: NodeActivity,
    /// Timestamp of the head turn that produced this activity. Consumers use it
    /// to choose the most recently active agent when several jobs are live.
    activity_updated_at: i64,
}

/// The cached pull-request facts for an issue's current execution, mirrored
/// straight from the owning `merge_requests` row: the Cairn-owned `status`
/// (open/merged/closed) plus the last-synced GitHub columns. These are exactly
/// the fields `merge_requests::queries::PR_COLUMNS` caches; nothing here is
/// fetched live.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuePrIndicator {
    pr_number: Option<i64>,
    pr_url: Option<String>,
    /// Cairn-owned lifecycle: `open` | `merged` | `closed`.
    status: String,
    github_state: Option<String>,
    review_decision: Option<String>,
    mergeable: Option<String>,
    checks_status: Option<String>,
    is_local: bool,
}

/// Live status rollup for one in-progress (active/waiting) issue — the unit the
/// project sidebar renders per issue row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueStatusIndicator {
    issue_id: String,
    /// Rolled up across the issue's current-execution jobs with
    /// `AwaitingInput > Running > Idle` precedence: awaiting-input is the
    /// actionable state, so it wins over a merely-running sibling job.
    activity: NodeActivity,
    /// The live (non-idle) jobs' agents, so the sidebar can show which agent is
    /// working. Empty when the issue is idle.
    agents: Vec<IssueAgentRef>,
    /// The issue's current pull request, if any.
    pr: Option<IssuePrIndicator>,
    /// Whether a current-execution job's turn-end check attempt is in flight
    /// (`jobs.turn_end_attempt_state`).
    checks_running: bool,
    /// Whether a latest non-PR artifact version is awaiting human confirmation.
    /// This deliberately excludes `create-pr`: open PR attention is represented
    /// by `pr`, not by the generic artifact-review glyph.
    artifact_waiting: bool,
}

/// Every live issue of a project with what its canonical execution stores:
/// the waiting-artifact count and its current pull request's row, by primary
/// key.
const ISSUE_ROWS_SQL: &str = "SELECT i.id, e.awaiting_artifacts,
        m.id, m.github_pr_number, m.github_pr_url, m.status, m.github_state,
        m.github_review, m.github_mergeable, m.checks_status, m.is_local
   FROM issues i INDEXED BY idx_issues_project_status
   LEFT JOIN executions e ON e.issue_id = i.id AND e.lifecycle = 'canonical'
   LEFT JOIN merge_requests m ON m.id = e.current_pr_id
  WHERE i.project_id = ?1 AND i.status IN ('active', 'waiting')";

/// The live jobs of a project's canonical executions
/// (`idx_jobs_sidebar_live`), each with its activity rank, whether its
/// turn-end checks run, and when its head turn last moved.
fn issue_live_jobs_sql() -> String {
    use cairn_db::stored_status::jobs::{
        SIDEBAR_ACTIVITY_RANK_SQL, SIDEBAR_CHECKS_RUNNING_SQL, SIDEBAR_LIVE_SQL,
    };
    format!(
        "SELECT j.issue_id, j.id, j.node_name, j.agent_config_id,
                {SIDEBAR_ACTIVITY_RANK_SQL}, {SIDEBAR_CHECKS_RUNNING_SQL},
                COALESCE(j.activity_at, j.updated_at)
           FROM jobs j INDEXED BY idx_jobs_sidebar_live
           JOIN executions e ON e.id = j.execution_id AND e.lifecycle = 'canonical'
          WHERE j.project_id = ?1 AND j.issue_id IS NOT NULL AND {SIDEBAR_LIVE_SQL}"
    )
}

/// One project's issue rows, read from its owning database.
pub async fn issue_status_for_project(
    dbs: &crate::db::DbState,
    project_id: &str,
) -> Result<Vec<IssueStatusIndicator>, CairnError> {
    let db = crate::execution::routing::owning_db_for_project(dbs, project_id)
        .await
        .map_err(|error| CairnError::Internal(error.to_string()))?;
    issue_status_indicators(&db, project_id).await
}

/// Every live (active or waiting) issue's sidebar row, from stored facts
/// only, in two indexed statements: the issues with their canonical
/// execution and its pull request, and the live jobs under canonical
/// executions. An issue's current execution is its canonical lineage, not its
/// highest seq; nothing here reads turns, prompts, permissions or artifacts.
pub async fn issue_status_indicators(
    db: &LocalDb,
    project_id: &str,
) -> Result<Vec<IssueStatusIndicator>, CairnError> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut out: Vec<IssueStatusIndicator> = Vec::new();
            let mut rows = conn
                .query(ISSUE_ROWS_SQL, params![project_id.as_str()])
                .await?;
            while let Some(row) = rows.next().await? {
                let pr = match row.opt_text(2)? {
                    Some(_) => Some(IssuePrIndicator {
                        pr_number: row.opt_i64(3)?,
                        pr_url: row.opt_text(4)?,
                        status: row.text(5)?,
                        github_state: row.opt_text(6)?,
                        review_decision: row.opt_text(7)?,
                        mergeable: row.opt_text(8)?,
                        checks_status: row.opt_text(9)?,
                        is_local: row.opt_i64(10)?.unwrap_or(0) != 0,
                    }),
                    None => None,
                };
                out.push(IssueStatusIndicator {
                    issue_id: row.text(0)?,
                    activity: NodeActivity::Idle,
                    agents: Vec::new(),
                    pr,
                    checks_running: false,
                    artifact_waiting: row.opt_i64(1)?.unwrap_or(0) > 0,
                });
            }
            drop(rows);
            let index: HashMap<String, usize> = out
                .iter()
                .enumerate()
                .map(|(at, indicator)| (indicator.issue_id.clone(), at))
                .collect();
            let mut rows = conn
                .query(issue_live_jobs_sql(), params![project_id.as_str()])
                .await?;
            while let Some(row) = rows.next().await? {
                let Some(&at) = index.get(&row.text(0)?) else {
                    continue;
                };
                let indicator = &mut out[at];
                let activity = activity_of_rank(row.i64(4)?);
                indicator.checks_running |= row.i64(5)? != 0;
                if activity == NodeActivity::Idle {
                    continue;
                }
                if activity == NodeActivity::AwaitingInput
                    || indicator.activity == NodeActivity::Idle
                {
                    indicator.activity = activity;
                }
                indicator.agents.push(IssueAgentRef {
                    job_id: row.text(1)?,
                    node_name: row.opt_text(2)?,
                    agent_config_id: row.opt_text(3)?,
                    activity,
                    activity_updated_at: row.opt_i64(6)?.unwrap_or(0),
                });
            }
            for indicator in &mut out {
                indicator.agents.sort_by(|a, b| {
                    b.activity_updated_at
                        .cmp(&a.activity_updated_at)
                        .then_with(|| a.job_id.cmp(&b.job_id))
                });
            }
            out.sort_by(|a, b| a.issue_id.cmp(&b.issue_id));
            Ok::<_, DbError>(out)
        })
    })
    .await
    .map_err(CairnError::from)
}

/// Whether `node_id`'s only context edge feeds an action node.
fn has_single_downstream_action(recipe: &RecipeSnapshot, node_id: &str) -> bool {
    let node_map: HashMap<&str, &RecipeNode> = recipe
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();
    let target_node_ids: Vec<&str> = recipe
        .edges
        .iter()
        .filter(|edge| edge.edge_type.to_string() == "context" && edge.source_node_id == node_id)
        .map(|edge| edge.target_node_id.as_str())
        .collect();

    if target_node_ids.len() != 1 {
        return false;
    }

    node_map
        .get(target_node_ids[0])
        .map(|node| node.node_type.to_string() == "action")
        .unwrap_or(false)
}

/// The derivations the stored sidebar reads replaced, kept as the oracle the
/// stored values are tested against. Nothing reads them in production.
#[cfg(test)]
pub(crate) mod sidebar_oracle {
    use super::*;
    use std::collections::BTreeMap;

    /// Every job of every thread, with the three facts the thread's activity
    /// used to be derived from at read time.
    const THREAD_STATUS_ROWS_SQL: &str = "SELECT
            t.id,
            j.id AS job_id,
            COALESCE(
                (SELECT ct.state FROM turns ct WHERE ct.id = j.current_turn_id),
                (SELECT tu.state
                   FROM turns tu
                  WHERE tu.job_id = j.id
                  ORDER BY tu.created_at DESC, tu.sequence DESC
                  LIMIT 1)
            ) AS head_turn_state,
            EXISTS (
                SELECT 1 FROM prompts p
                 WHERE p.turn_id = j.current_turn_id
                   AND p.response IS NULL
                   AND p.withdrawn_at IS NULL
            ) AS has_pending_prompt,
            EXISTS (
                SELECT 1 FROM permission_requests pr
                 LEFT JOIN runs r ON pr.run_id = r.id
                 WHERE COALESCE(pr.job_id, r.job_id) = j.id
                   AND pr.status = 'pending'
            ) AS has_pending_permission
       FROM threads t
       LEFT JOIN jobs j ON j.thread_id = t.id
      WHERE t.project_id = ?1";

    /// `AwaitingInput > Running > Idle`.
    pub(crate) fn rollup(activities: impl IntoIterator<Item = NodeActivity>) -> NodeActivity {
        let mut rolled = NodeActivity::Idle;
        for activity in activities {
            match activity {
                NodeActivity::AwaitingInput => return NodeActivity::AwaitingInput,
                NodeActivity::Running => rolled = NodeActivity::Running,
                NodeActivity::Idle => {}
            }
        }
        rolled
    }

    /// A project's thread rows as they were derived at read time.
    pub(crate) async fn thread_status(
        db: &LocalDb,
        private_db: &LocalDb,
        project_id: &str,
    ) -> Vec<ThreadStatusIndicator> {
        let project = project_id.to_string();
        let (activity, unread) = db
            .read(|conn| {
                let project = project.clone();
                Box::pin(async move {
                    // Each thread's activity, and whether any job holds an open
                    // question or an open permission.
                    let mut activity: BTreeMap<String, (NodeActivity, bool, bool)> =
                        BTreeMap::new();
                    let mut rows = conn
                        .query(THREAD_STATUS_ROWS_SQL, params![project.as_str()])
                        .await?;
                    while let Some(row) = rows.next().await? {
                        let question = row.i64(3)? != 0;
                        let permission = row.i64(4)? != 0;
                        let derived =
                            derive_node_activity(row.opt_text(2)?.as_deref(), question, permission);
                        let entry = activity.entry(row.text(0)?).or_insert((
                            NodeActivity::Idle,
                            false,
                            false,
                        ));
                        *entry = (
                            rollup([entry.0, derived]),
                            entry.1 || question,
                            entry.2 || permission,
                        );
                    }
                    drop(rows);
                    let mut unread: HashMap<String, ThreadUnread> = HashMap::new();
                    let mut rows = conn
                        .query(thread_unread_rows_sql(), params![project.as_str()])
                        .await?;
                    while let Some(row) = rows.next().await? {
                        let entry = unread.entry(row.text(0)?).or_default();
                        entry.count = entry.count.max(row.i64(1)?).min(UNREAD_COUNT_CAP);
                        entry.latest_event_rowid = entry.latest_event_rowid.max(row.i64(2)?);
                    }
                    Ok::<_, DbError>((activity, unread))
                })
            })
            .await
            .unwrap();
        let tenets = thread_pending_tenet_counts(db, project_id).await.unwrap();
        let requests = thread_pending_request_counts(db, private_db, project_id)
            .await
            .unwrap();
        activity
            .into_iter()
            .map(|(thread_id, (activity, question, permission))| {
                let unread = unread.get(&thread_id).copied().unwrap_or_default();
                ThreadStatusIndicator {
                    activity,
                    awaiting_question: question && !permission,
                    unread_count: unread.count,
                    latest_event_rowid: unread.latest_event_rowid,
                    pending_tenet_count: tenets.get(&thread_id).copied().unwrap_or_default(),
                    pending_request_count: requests.get(&thread_id).copied().unwrap_or_default(),
                    thread_id,
                }
            })
            .collect()
    }

    /// Every job of each live issue's highest-seq execution with the three
    /// facts its activity was derived from, and when its current turn moved.
    const ISSUE_STATUS_JOB_ROWS_SQL: &str = "SELECT
        i.id AS issue_id,
        j.id AS job_id,
        j.node_name,
        j.agent_config_id,
        COALESCE(
            (SELECT ct.state FROM turns ct WHERE ct.id = j.current_turn_id),
            (SELECT t.state
               FROM turns t
              WHERE t.job_id = j.id
              ORDER BY t.created_at DESC, t.sequence DESC
              LIMIT 1)
        ) AS head_turn_state,
        COALESCE(
            (SELECT ct.updated_at FROM turns ct WHERE ct.id = j.current_turn_id),
            j.updated_at
        ) AS activity_updated_at,
        EXISTS (
            SELECT 1 FROM prompts p
             WHERE p.turn_id = j.current_turn_id
               AND p.response IS NULL
               AND p.withdrawn_at IS NULL
        ) AS has_pending_prompt,
        EXISTS (
            SELECT 1 FROM permission_requests pr
             LEFT JOIN runs r ON pr.run_id = r.id
             WHERE COALESCE(pr.job_id, r.job_id) = j.id
               AND pr.status = 'pending'
        ) AS has_pending_permission,
        j.turn_end_attempt_state
     FROM issues i
     JOIN jobs j ON j.issue_id = i.id
     WHERE i.project_id = ?1
       AND i.status IN ('active', 'waiting')
       AND j.execution_id = (
           SELECT e.id FROM executions e
            WHERE e.issue_id = i.id
            ORDER BY e.seq DESC
            LIMIT 1
       )";

    /// The pull requests of each live issue's highest-seq execution, open
    /// first, then the most recently updated.
    const ISSUE_STATUS_PR_ROWS_SQL: &str = "WITH current_jobs AS (
        SELECT i.id AS issue_id, j.id AS job_id
          FROM issues i
          JOIN jobs j ON j.issue_id = i.id
         WHERE i.project_id = ?1
           AND i.status IN ('active', 'waiting')
           AND j.execution_id = (
               SELECT e.id FROM executions e
                WHERE e.issue_id = i.id
                ORDER BY e.seq DESC
                LIMIT 1
           )
    ), owned_merge_requests AS (
        SELECT cj.issue_id, m.*
          FROM current_jobs cj
          JOIN merge_requests m ON m.job_id = cj.job_id
        UNION ALL
        SELECT cj.issue_id, m.*
          FROM current_jobs cj
          JOIN action_runs ar ON ar.parent_job_id = cj.job_id
          JOIN merge_requests m ON m.job_id = ar.id
    )
    SELECT issue_id, github_pr_number, github_pr_url, status, github_state,
           github_review, github_mergeable, checks_status, is_local
      FROM owned_merge_requests
     ORDER BY issue_id,
              CASE status WHEN 'open' THEN 0 ELSE 1 END,
              updated_at DESC";

    /// Live issues whose highest-seq execution has a chain ending in an
    /// unconfirmed, non-create-pr artifact version.
    const ISSUE_STATUS_ARTIFACT_SQL: &str = "SELECT DISTINCT i.id
       FROM issues i
       JOIN jobs j ON j.issue_id = i.id
       JOIN artifacts a ON a.job_id = j.id
      WHERE i.project_id = ?1
        AND i.status IN ('active', 'waiting')
        AND j.execution_id = (
            SELECT e.id FROM executions e
             WHERE e.issue_id = i.id
             ORDER BY e.seq DESC
             LIMIT 1
        )
        AND a.artifact_type != 'create-pr'
        AND a.confirmed = 0
        AND NOT EXISTS (
            SELECT 1 FROM artifacts newer
             WHERE newer.job_id = a.job_id
               AND newer.output_name IS a.output_name
               AND newer.version > a.version
        )";

    /// A project's issue rows as they were derived at read time, with
    /// `checks_running` from each current job's attempt state (where the
    /// in-memory decoration used to put it). Agents carry no timestamp: the
    /// old one was the current turn's `updated_at`, the stored one is when
    /// the head turn last moved, and only their order is shown.
    pub(crate) async fn issue_status(db: &LocalDb, project_id: &str) -> Vec<IssueStatusIndicator> {
        let project = project_id.to_string();
        db.read(|conn| {
            let project = project.clone();
            Box::pin(async move {
                let mut out: BTreeMap<String, IssueStatusIndicator> = BTreeMap::new();
                let mut rows = conn
                    .query(
                        "SELECT id FROM issues WHERE project_id = ?1 AND status IN ('active', 'waiting')",
                        params![project.as_str()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    out.insert(
                        issue_id.clone(),
                        IssueStatusIndicator {
                            issue_id,
                            activity: NodeActivity::Idle,
                            agents: Vec::new(),
                            pr: None,
                            checks_running: false,
                            artifact_waiting: false,
                        },
                    );
                }
                drop(rows);
                let mut rows = conn
                    .query(ISSUE_STATUS_JOB_ROWS_SQL, params![project.as_str()])
                    .await?;
                while let Some(row) = rows.next().await? {
                    let indicator = out.get_mut(&row.text(0)?).expect("a live issue");
                    let activity = derive_node_activity(
                        row.opt_text(4)?.as_deref(),
                        row.i64(6)? != 0,
                        row.i64(7)? != 0,
                    );
                    indicator.activity = rollup([indicator.activity, activity]);
                    indicator.checks_running |= row.opt_text(8)?.is_some_and(|state| {
                        cairn_db::stored_status::jobs::TURN_END_ATTEMPT_ACTIVE_STATES
                            .contains(&state.as_str())
                    });
                    if activity != NodeActivity::Idle {
                        indicator.agents.push(IssueAgentRef {
                            job_id: row.text(1)?,
                            node_name: row.opt_text(2)?,
                            agent_config_id: row.opt_text(3)?,
                            activity,
                            activity_updated_at: 0,
                        });
                    }
                }
                drop(rows);
                let mut rows = conn
                    .query(ISSUE_STATUS_PR_ROWS_SQL, params![project.as_str()])
                    .await?;
                while let Some(row) = rows.next().await? {
                    let indicator = out.get_mut(&row.text(0)?).expect("a live issue");
                    if indicator.pr.is_none() {
                        indicator.pr = Some(IssuePrIndicator {
                            pr_number: row.opt_i64(1)?,
                            pr_url: row.opt_text(2)?,
                            status: row.text(3)?,
                            github_state: row.opt_text(4)?,
                            review_decision: row.opt_text(5)?,
                            mergeable: row.opt_text(6)?,
                            checks_status: row.opt_text(7)?,
                            is_local: row.opt_i64(8)?.unwrap_or(0) != 0,
                        });
                    }
                }
                drop(rows);
                let mut rows = conn
                    .query(ISSUE_STATUS_ARTIFACT_SQL, params![project.as_str()])
                    .await?;
                while let Some(row) = rows.next().await? {
                    out.get_mut(&row.text(0)?)
                        .expect("a live issue")
                        .artifact_waiting = true;
                }
                Ok::<_, DbError>(out.into_values().map(without_times).collect())
            })
        })
        .await
        .unwrap()
    }

    /// An issue row with its agents' timestamps dropped and the agents in
    /// job order, for comparison.
    pub(crate) fn without_times(mut indicator: IssueStatusIndicator) -> IssueStatusIndicator {
        for agent in &mut indicator.agents {
            agent.activity_updated_at = 0;
        }
        indicator.agents.sort_by(|a, b| a.job_id.cmp(&b.job_id));
        indicator
    }

    /// The stored issue rows, timestamps dropped.
    pub(crate) async fn stored_issue_status(
        db: &LocalDb,
        project_id: &str,
    ) -> Vec<IssueStatusIndicator> {
        issue_status_indicators(db, project_id)
            .await
            .unwrap()
            .into_iter()
            .map(without_times)
            .collect()
    }

    /// The stored issue rows equal what the oracle derives, or the test fails
    /// naming `step`. The oracle's highest-seq execution and the stored
    /// canonical one are the same execution in every walk that calls this.
    pub(crate) async fn assert_issue_status_is_derived(db: &LocalDb, project_id: &str, step: &str) {
        assert_eq!(
            stored_issue_status(db, project_id).await,
            issue_status(db, project_id).await,
            "issue status after {step}"
        );
    }

    /// The stored thread rows equal what the oracle derives, or the test
    /// fails naming `step`.
    pub(crate) async fn assert_thread_status_is_derived(
        db: &LocalDb,
        project_id: &str,
        step: &str,
    ) {
        let stored = thread_status_indicators(db, db, project_id).await.unwrap();
        let derived = thread_status(db, db, project_id).await;
        assert_eq!(stored, derived, "thread status after {step}");
    }
}

#[cfg(test)]
mod tests {
    use super::{
        derive_node_activity, issue_status_indicators, mark_thread_viewed, thread_live_activity,
        thread_unread_counts, JobTabs, NodeActivity,
    };
    use crate::storage::{LocalDb, RowExt};
    use cairn_db::turso::params;

    #[test]
    fn idle_when_head_turn_terminal() {
        for state in ["complete", "failed", "yielded", "interrupted", "cancelled"] {
            assert_eq!(
                derive_node_activity(Some(state), false, false),
                NodeActivity::Idle,
                "terminal/yielded head turn with no waits is idle: {state}"
            );
        }
    }

    #[test]
    fn running_when_head_turn_live() {
        assert_eq!(
            derive_node_activity(Some("pending"), false, false),
            NodeActivity::Running
        );
        assert_eq!(
            derive_node_activity(Some("running"), false, false),
            NodeActivity::Running
        );
    }

    #[test]
    fn awaiting_input_on_pending_prompt_regardless_of_turn_state() {
        // A prompt wait yields the head turn, so awaiting-input must win even when
        // the head turn reads `yielded` (the durable-wait case) — not just while
        // it is still `running` (the inline-wait window).
        assert_eq!(
            derive_node_activity(Some("yielded"), true, false),
            NodeActivity::AwaitingInput
        );
        assert_eq!(
            derive_node_activity(Some("running"), true, false),
            NodeActivity::AwaitingInput
        );
    }

    #[test]
    fn awaiting_input_outranks_running() {
        assert_eq!(
            derive_node_activity(Some("running"), false, true),
            NodeActivity::AwaitingInput
        );
    }

    async fn exec(db: &LocalDb, sql: &'static str) {
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn test_db() -> LocalDb {
        let path = tempfile::tempdir().unwrap().keep().join("node-status.db");
        LocalDb::open_migrated_for_test(path).await.unwrap()
    }

    #[tokio::test]
    async fn job_head_survives_session_sequence_reset() {
        let db = stored_threads_fixture().await;
        db.execute_script(
            "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('old-session', 'j-run', 'claude', 'open', 1, 1, 1),
                      ('current-session', 'j-run', 'claude', 'open', 2, 2, 2);
             INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('old-head', 'old-session', 'j-run', 283, 'complete', 'initial', 1, 1),
                      ('current-first', 'current-session', 'j-run', 1, 'complete', 'initial', 2, 2),
                      ('running-head', 'current-session', 'j-run', 2, 'running', 'initial', 3, 3);
             UPDATE jobs SET current_session_id = 'current-session', current_turn_id = 'running-head'
               WHERE id = 'j-run';",
        )
        .await
        .unwrap();
        let head = super::get_head_turn_for_job(&db, "j-run")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.id, "running-head");
        assert_eq!(head.sequence, 2);
        assert_eq!(head.state, crate::models::TurnState::Running);

        // Without a pointer, recency still outranks session-local sequence.
        db.execute(
            "UPDATE jobs SET current_turn_id = NULL WHERE id = 'j-run'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            super::get_head_turn_for_job(&db, "j-run")
                .await
                .unwrap()
                .unwrap()
                .id,
            "running-head"
        );
        // An explicit pointer wins over recency.
        db.execute(
            "UPDATE jobs SET current_turn_id = 'old-head' WHERE id = 'j-run'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            super::get_head_turn_for_job(&db, "j-run")
                .await
                .unwrap()
                .unwrap()
                .id,
            "old-head"
        );
        assert!(super::get_head_turn_for_job(&db, "j-other")
            .await
            .unwrap()
            .is_none());
        assert!(super::get_head_turn_for_job(&db, "missing")
            .await
            .unwrap()
            .is_none());
    }

    // ── Per-thread unread transcript counts ────────────────────────────────

    #[test]
    fn the_tab_rule() {
        let tabs = |status, has_artifact, downstream| {
            let tabs = JobTabs::for_job(status, has_artifact, downstream);
            (tabs.available_tabs.join(","), tabs.initial_tab)
        };
        let chat = || ("chat".to_string(), "chat".to_string());
        assert_eq!(tabs("complete", false, false), chat(), "no artifact");
        assert_eq!(
            tabs("complete", true, true),
            chat(),
            "an artifact feeding one action shows on that action"
        );
        assert_eq!(
            tabs("complete", true, false),
            ("chat,artifact".to_string(), "artifact".to_string())
        );
        assert_eq!(
            tabs("running", true, false),
            ("chat,artifact".to_string(), "chat".to_string()),
            "a running job opens on chat"
        );
    }

    // ── Per-thread unread transcript counts ────────────────────────────────

    /// One project with a thread per case, each job's stored facts written
    /// directly: the read's precedence and cap, not the writers, are what
    /// this pins (the writers are held to the oracle in
    /// `notifications::stored_tests`).
    async fn stored_threads_fixture() -> LocalDb {
        let db = test_db().await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'T', 'cairn', '/tmp/r', 1, 1),
                      ('q', 'default', 'Q', 'other', '/tmp/q', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-run', 'p', 'run', 'active', 'none', 1, 1),
                      ('t-ask', 'p', 'ask', 'active', 'none', 1, 1),
                      ('t-owed', 'p', 'owed', 'active', 'none', 1, 1),
                      ('t-checks', 'p', 'checks', 'active', 'none', 1, 1),
                      ('t-empty', 'p', 'empty', 'active', 'none', 1, 1),
                      ('t-question', 'p', 'question', 'active', 'none', 1, 1),
                      ('t-permission', 'p', 'permission', 'active', 'none', 1, 1),
                      ('t-other', 'q', 'other', 'active', 'none', 1, 1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, status, created_at, updated_at, uri_segment)
               VALUES ('j-run', 't-run', 'p', 'thread', 'running', 1, 1, 'thread'),
                      ('j-ask', 't-ask', 'p', 'thread', 'running', 1, 1, 'thread'),
                      ('j-ask-task', 't-ask', 'p', 'task', 'running', 1, 1, 'task'),
                      ('j-owed', 't-owed', 'p', 'thread', 'idle', 1, 1, 'thread'),
                      ('j-checks', 't-checks', 'p', 'thread', 'idle', 1, 1, 'thread'),
                      ('j-question', 't-question', 'p', 'thread', 'running', 1, 1, 'thread'),
                      ('j-permission', 't-permission', 'p', 'thread', 'running', 1, 1, 'thread'),
                      ('j-other', 't-other', 'q', 'thread', 'running', 1, 1, 'thread');
             UPDATE jobs SET head_turn = 'running' WHERE id IN ('j-run', 'j-ask-task', 'j-other');
             UPDATE jobs SET open_permissions = 1, open_questions = 1 WHERE id = 'j-ask';
             UPDATE jobs SET open_questions = 1 WHERE id = 'j-question';
             UPDATE jobs SET open_permissions = 1 WHERE id = 'j-permission';
             UPDATE jobs SET head_turn = 'resume_owed' WHERE id = 'j-owed';
             UPDATE jobs SET turn_end_attempt_state = 'claimed' WHERE id = 'j-checks';
             INSERT INTO thread_read_positions
                    (thread_id, acknowledged_event_rowid, updated_at, unread_count, latest_event_rowid)
               VALUES ('t-run', 10, 1, 150, 900), ('t-ask', 40, 1, 2, 30);",
        )
        .await
        .unwrap();
        db
    }

    /// Awaiting input beats running beats idle across a thread's jobs; an owed
    /// resume is running; checks alone are not; a thread with no live job is
    /// idle; the unread count is capped at read and its rowid is never behind
    /// the acknowledged one. Awaiting on questions alone is told apart from
    /// awaiting with a permission open, which is the operator's.
    /// The third column is `awaiting_question`.
    #[tokio::test]
    async fn a_thread_row_is_its_live_jobs_stored_facts_by_precedence() {
        let db = stored_threads_fixture().await;
        let rows = super::thread_status_indicators(&db, &db, "p")
            .await
            .unwrap();
        let shown: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row.thread_id.as_str(),
                    row.activity,
                    row.awaiting_question,
                    row.unread_count,
                    row.latest_event_rowid,
                )
            })
            .collect();
        assert_eq!(
            shown,
            vec![
                ("t-ask", NodeActivity::AwaitingInput, false, 2, 40),
                ("t-checks", NodeActivity::Idle, false, 0, 0),
                ("t-empty", NodeActivity::Idle, false, 0, 0),
                ("t-owed", NodeActivity::Running, false, 0, 0),
                ("t-permission", NodeActivity::AwaitingInput, false, 0, 0),
                ("t-question", NodeActivity::AwaitingInput, true, 0, 0),
                (
                    "t-run",
                    NodeActivity::Running,
                    false,
                    super::UNREAD_COUNT_CAP,
                    900
                ),
            ]
        );

        // The read-time oracle, given the pending permission row the stored
        // counter stands for, agrees: a permission alone is not a question.
        db.execute_script(
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at, start_mode)
               VALUES ('r-permission', 'p', 'j-permission', 'live', 1, 1, 'resume');
             INSERT INTO permission_requests (id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at)
               VALUES ('perm', 'r-permission', 'j-permission', 'u1', 'Bash', '{}', 'pending', 1);",
        )
        .await
        .unwrap();
        let derived = super::sidebar_oracle::thread_status(&db, &db, "p").await;
        let permission = derived
            .iter()
            .find(|row| row.thread_id == "t-permission")
            .unwrap();
        assert_eq!(
            (permission.activity, permission.awaiting_question),
            (NodeActivity::AwaitingInput, false)
        );
    }

    /// The activity read seeks the partial index by project, and the whole
    /// read is its four indexed statements plus the request census's thread
    /// lookup, whatever the transcripts hold.
    #[tokio::test]
    async fn the_thread_read_seeks_the_live_index_in_five_statements() {
        let db = stored_threads_fixture().await;
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {}", super::thread_live_activity_sql()),
                params!["p"],
                |row| row.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(plan.contains("idx_jobs_sidebar_live"), "{plan}");
        let before = db.read_statement_count();
        super::thread_status_indicators(&db, &db, "p")
            .await
            .unwrap();
        assert_eq!(db.read_statement_count() - before, 5);
    }

    /// A head-turn write announces the thread rollup for a thread's job and
    /// the issue rollup for an issue's, on commit, and nothing when it changes
    /// nothing.
    #[tokio::test]
    async fn a_head_turn_write_announces_the_rollups_its_job_feeds() {
        use cairn_db::stored_status::{jobs, projection, take_delivered_on_this_thread};
        let db = stored_threads_fixture().await;
        db.execute_script(
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i', 'p', 1, 'T', 'active', 1, 1);
             INSERT INTO jobs (id, issue_id, project_id, node_name, status, created_at, updated_at)
               VALUES ('j-issue', 'i', 'p', 'builder', 'running', 1, 1);",
        )
        .await
        .unwrap();
        let _ = take_delivered_on_this_thread();
        async fn write(db: &LocalDb, job: &'static str, head: jobs::HeadTurn) -> bool {
            db.write(move |conn| {
                Box::pin(async move { jobs::set_head_turn(conn, job, head, 5).await })
            })
            .await
            .unwrap()
            .changed()
        }
        assert!(write(&db, "j-run", jobs::HeadTurn::Idle).await);
        assert_eq!(
            take_delivered_on_this_thread(),
            vec![(projection::THREAD_STATUS.to_string(), "p".to_string())]
        );
        assert!(write(&db, "j-issue", jobs::HeadTurn::Running).await);
        assert_eq!(
            take_delivered_on_this_thread(),
            vec![(projection::ISSUE_STATUS.to_string(), "p".to_string())]
        );
        assert!(!write(&db, "j-issue", jobs::HeadTurn::Running).await);
        assert!(take_delivered_on_this_thread().is_empty());
    }

    async fn latest_rowid_for(db: &LocalDb, thread_id: &str) -> i64 {
        thread_unread_counts(db, "p")
            .await
            .unwrap()
            .get(thread_id)
            .map(|unread| unread.latest_event_rowid)
            .unwrap_or(-1)
    }

    // ── Issue-level (project-scoped) status indicators ──────────────────────

    // ========================================================================
    // Cost of the sidebar census at production scale
    // ========================================================================

    /// Seed one project shaped like a long-lived workspace: a few dozen threads
    /// with real transcripts behind them, and an order of magnitude more
    /// issue-node jobs whose writes must not be able to move a thread row.
    ///
    /// The proportions come from the sample in CAIRN-4331 (32 threads / 15,119
    /// jobs / 1.5M events, of which ~45k are top-level thread-session entries),
    /// scaled down to keep the seed under a few seconds while preserving the one
    /// property that drives cost: transcript length per thread.
    /// `caught_up` decides which side of the watermark the transcript sits on.
    /// It is the whole difference between the two cost regimes: a thread the
    /// operator has read has NOTHING above its watermark, so a count that filters
    /// on the watermark finds no match and never terminates early, while a thread
    /// nobody has opened satisfies the filter immediately. Production is mostly
    /// the first kind, so a benchmark that only seeds the second measures the
    /// easy case and reports a win that does not exist.
    async fn census_fixture_read(
        threads: usize,
        events_per_thread: usize,
        caught_up: bool,
    ) -> LocalDb {
        let db = test_db().await;
        exec(
            &db,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'T', 'cairn', '/tmp/r', 1, 1)",
        )
        .await;
        db.write(move |conn| {
            Box::pin(async move {
                for thread in 0..threads {
                    let thread_id = format!("th{thread}");
                    let job_id = format!("th{thread}-session");
                    let session_id = format!("s{thread}");
                    let run_id = format!("r{thread}");
                    conn.execute(
                        "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
                         VALUES (?1, 'p', ?1, 'active', 'none', 1, 1)",
                        params![thread_id.as_str()],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO jobs(id, thread_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                         VALUES (?1, ?2, 'p', 'thread', 'idle', 1, 1, 'thread')",
                        params![job_id.as_str(), thread_id.as_str()],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO sessions(id, job_id, created_at, updated_at) VALUES (?1, ?2, 1, 1)",
                        params![session_id.as_str(), job_id.as_str()],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO runs(id, job_id, created_at, updated_at) VALUES (?1, ?2, 1, 1)",
                        params![run_id.as_str(), job_id.as_str()],
                    )
                    .await?;
                    for seq in 0..events_per_thread {
                        conn.execute(
                            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type,
                                                data, created_at, parent_tool_use_id)
                             VALUES (?1, ?2, ?3, ?4, 1, 'assistant', '{}', 1, NULL)",
                            params![
                                format!("e{thread}-{seq}"),
                                run_id.as_str(),
                                session_id.as_str(),
                                seq as i64
                            ],
                        )
                        .await?;
                    }
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        if caught_up {
            for thread in 0..threads {
                let thread_id = format!("th{thread}");
                let latest = latest_rowid_for(&db, &thread_id).await;
                mark_thread_viewed(&db, &thread_id, latest, 1)
                    .await
                    .unwrap();
            }
        }
        db
    }

    /// Seed in-progress issues alongside the threads, each with a current
    /// execution and a handful of jobs under it. The issue rollup's cost tracks
    /// this, not transcript length: it reads no events at all.
    async fn seed_issues(db: &LocalDb, issues: usize, jobs_per_issue: usize) {
        db.write(move |conn| {
            Box::pin(async move {
                for issue in 0..issues {
                    let issue_id = format!("i{issue}");
                    let execution_id = format!("x{issue}");
                    conn.execute(
                        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                         VALUES (?1, 'p', ?2, 'T', 'active', 1, 1)",
                        params![issue_id.as_str(), issue as i64 + 1],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO executions(id, recipe_id, issue_id, project_id, seq, status, started_at)
                         VALUES (?1, 'r', ?2, 'p', 1, 'running', 1)",
                        params![execution_id.as_str(), issue_id.as_str()],
                    )
                    .await?;
                    for job in 0..jobs_per_issue {
                        conn.execute(
                            "INSERT INTO jobs(id, issue_id, execution_id, project_id, node_name,
                                              status, created_at, updated_at)
                             VALUES (?1, ?2, ?3, 'p', 'builder', 'running', 1, 1)",
                            params![
                                format!("i{issue}-j{job}"),
                                issue_id.as_str(),
                                execution_id.as_str()
                            ],
                        )
                        .await?;
                    }
                }
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// An issue whose canonical execution is seq 1 and whose seq 2 is a
    /// gated next attempt: each execution has a live job and a pull request.
    async fn two_lineages_fixture() -> LocalDb {
        let db = test_db().await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'T', 'cairn', '/tmp/r', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i', 'p', 1, 'T', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, seq, status, started_at, lifecycle)
               VALUES ('e1', 'r', 'i', 'p', 1, 'running', 1, 'canonical'),
                      ('e2', 'r', 'i', 'p', 2, 'pending', 2, 'pending');
             INSERT INTO jobs (id, issue_id, execution_id, project_id, node_name, status, created_at, updated_at)
               VALUES ('j1', 'i', 'e1', 'p', 'builder', 'running', 1, 1),
                      ('j2', 'i', 'e2', 'p', 'planner', 'running', 1, 1);
             INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s1', 'j1', 1, 1), ('s2', 'j2', 1, 1);
             INSERT INTO runs (id, job_id, created_at, updated_at) VALUES ('r1', 'j1', 1, 1), ('r2', 'j2', 1, 1);
             INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'j1', 1, 'running', 'initial', 1, 1),
                      ('t2', 's2', 'r2', 'j2', 1, 'running', 'initial', 1, 1);
             UPDATE jobs SET current_turn_id = 't1', head_turn = 'running', activity_at = 5 WHERE id = 'j1';
             UPDATE jobs SET current_turn_id = 't2', head_turn = 'running', activity_at = 6 WHERE id = 'j2';
             INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES ('mr1', 'j1', 'p', 'i', 'One', 'agent/one', 'main', 'open', 1, 1),
                      ('mr2', 'j2', 'p', 'i', 'Two', 'agent/two', 'main', 'open', 2, 2);",
        )
        .await
        .unwrap();
        for mr in ["mr1", "mr2"] {
            let _ = db
                .write(move |conn| {
                    Box::pin(async move {
                        cairn_db::stored_status::notifications::pr_row_opened(conn, mr).await
                    })
                })
                .await
                .unwrap();
        }
        db
    }

    /// An issue's current execution is its canonical lineage: a higher-seq
    /// execution off it (a gated next attempt) does not take over the row's
    /// activity, agents or pull request, though the old highest-seq
    /// derivation would hand them all to it.
    #[tokio::test]
    async fn a_higher_seq_execution_off_the_canonical_lineage_does_not_take_over_the_issue() {
        use super::sidebar_oracle::{issue_status, stored_issue_status};
        let db = two_lineages_fixture().await;
        let stored = stored_issue_status(&db, "p").await;
        assert_eq!(stored.len(), 1);
        let row = &stored[0];
        assert_eq!(row.activity, NodeActivity::Running);
        assert_eq!(
            row.agents
                .iter()
                .map(|agent| agent.job_id.as_str())
                .collect::<Vec<_>>(),
            vec!["j1"]
        );
        assert_eq!(row.pr.as_ref().map(|pr| pr.status.as_str()), Some("open"));
        let derived = issue_status(&db, "p").await;
        assert_eq!(
            derived[0]
                .agents
                .iter()
                .map(|agent| agent.job_id.as_str())
                .collect::<Vec<_>>(),
            vec!["j2"],
            "MAX(seq) picks e2"
        );
        assert_ne!(stored, derived);

        // The next attempt starts: it becomes the canonical lineage, and the
        // row follows it with no write but the lineage's own.
        db.execute_script(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'e1';
             UPDATE executions SET lifecycle = 'canonical' WHERE id = 'e2';",
        )
        .await
        .unwrap();
        assert_eq!(
            stored_issue_status(&db, "p").await,
            issue_status(&db, "p").await
        );
    }

    /// The issue read is two statements, each on its index: issues by
    /// project and status, and the live jobs through the sidebar's partial
    /// index.
    #[tokio::test]
    async fn the_issue_read_seeks_its_indexes_in_two_statements() {
        let db = two_lineages_fixture().await;
        let plan = |sql: String| {
            let db = &db;
            async move {
                db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), params!["p"], |row| {
                    row.text(3)
                })
                .await
                .unwrap()
                .join("\n")
            }
        };
        let issues = plan(super::ISSUE_ROWS_SQL.to_string()).await;
        assert!(issues.contains("idx_issues_project_status"), "{issues}");
        assert!(
            issues.contains("SEARCH e USING INDEX") && issues.contains("SEARCH m USING INDEX"),
            "the execution and its pull request are seeks: {issues}"
        );
        let jobs = plan(super::issue_live_jobs_sql()).await;
        assert!(jobs.contains("idx_jobs_sidebar_live"), "{jobs}");
        let before = db.read_statement_count();
        issue_status_indicators(&db, "p").await.unwrap();
        assert_eq!(db.read_statement_count() - before, 2);
    }

    /// A pull request opened by a PR action run under a job belongs to that
    /// job's execution, and the most recently opened one is the row's.
    #[tokio::test]
    async fn the_row_shows_its_canonical_executions_most_recently_opened_pull_request() {
        let db = two_lineages_fixture().await;
        db.execute_script(
            "INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at, parent_job_id)
               VALUES ('ar', 'e1', 'pr', 'builtin:pr', 'i', 'p', 'blocked', 3, 'j1');
             UPDATE merge_requests SET status = 'merged' WHERE id = 'mr1';
             INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, github_pr_number)
               VALUES ('mr3', 'ar', 'p', 'i', 'Three', 'agent/three', 'main', 'open', 3, 3, 33);",
        )
        .await
        .unwrap();
        let _ = cairn_db::stored_status::take_delivered_on_this_thread();
        let opened = db
            .write(|conn| {
                Box::pin(async move {
                    cairn_db::stored_status::notifications::pr_row_opened(conn, "mr3").await
                })
            })
            .await
            .unwrap();
        assert!(opened.changed());
        assert!(cairn_db::stored_status::take_delivered_on_this_thread()
            .contains(&("issue_status".to_string(), "p".to_string())));
        let rows = issue_status_indicators(&db, "p").await.unwrap();
        assert_eq!(rows[0].pr.as_ref().and_then(|pr| pr.pr_number), Some(33));
    }

    /// What the sidebar census costs, printed rather than asserted.
    ///
    /// Ignored by default: it is a measurement, and a wall-clock threshold in CI
    /// would be a flake. Run it deliberately when changing either rollup's SQL or
    /// its indexes:
    ///
    /// ```text
    /// cargo test -p cairn-core --features test-utils --lib census_cost -- --ignored --nocapture
    /// ```
    ///
    /// The property it exists to expose is SHAPE, not absolute milliseconds:
    /// doubling `events_per_thread` must not double the reported cost. A rollup
    /// whose cost tracks transcript length is one that re-reads the whole
    /// transcript per sidebar poll, which is the defect CAIRN-4331 fixed.
    #[tokio::test]
    #[ignore = "measurement, not an assertion; run with --ignored --nocapture"]
    async fn census_cost_at_production_scale() {
        for caught_up in [true, false] {
            for events_per_thread in [500usize, 1000, 2000] {
                let db = census_fixture_read(30, events_per_thread, caught_up).await;
                // One untimed pass so the comparison is between warm page caches.
                thread_live_activity(&db, "p").await.unwrap();
                thread_unread_counts(&db, "p").await.unwrap();

                let started = std::time::Instant::now();
                for _ in 0..5 {
                    thread_live_activity(&db, "p").await.unwrap();
                }
                let activity = started.elapsed() / 5;

                let started = std::time::Instant::now();
                for _ in 0..5 {
                    thread_unread_counts(&db, "p").await.unwrap();
                }
                let unread = started.elapsed() / 5;

                let regime = if caught_up { "read " } else { "unread" };
                println!(
                    "[{regime}] 30 threads x {events_per_thread} events: activity {activity:?}, unread {unread:?}"
                );
            }
        }

        // The issue rollup, whose cost tracks in-progress issues rather than
        // transcript length. This number is what one rebuild costs outright,
        // before the floor bounds how often it is paid.
        for issues in [25usize, 50, 100] {
            let db = census_fixture_read(4, 200, true).await;
            seed_issues(&db, issues, 3).await;
            issue_status_indicators(&db, "p").await.unwrap();

            let started = std::time::Instant::now();
            for _ in 0..5 {
                issue_status_indicators(&db, "p").await.unwrap();
            }
            println!(
                "[issues] {issues} active issues x 3 jobs: {:?}",
                started.elapsed() / 5
            );
        }
    }

    // ── Live-agent census ──────────────────────────────────────────────────

    /// A thread with four live agents (a running session, a task under it, one
    /// awaiting a question on a yielded turn, one awaiting a permission on a
    /// complete turn) beside `history` finished jobs, each with resolved turns,
    /// an answered prompt, a withdrawn prompt and a resolved permission.
    async fn census_fixture(history: usize) -> LocalDb {
        let db = test_db().await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'T', 'cairn', '/tmp/r', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t', 'p', 'run', 'active', 'none', 1, 1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, status, created_at, updated_at, uri_segment, parent_job_id)
               VALUES ('j-run', 't', 'p', 'thread', 'running', 1, 1, 'thread', NULL),
                      ('j-task', 't', 'p', 'task', 'running', 1, 1, 'scout', 'j-run'),
                      ('j-ask', 't', 'p', 'thread', 'running', 1, 1, 'thread', NULL),
                      ('j-perm', 't', 'p', 'thread', 'running', 1, 1, 'thread', NULL);
             INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('s-run', 'j-run', 'claude', 'open', 1, 1, 1),
                      ('s-task', 'j-task', 'claude', 'open', 1, 1, 1),
                      ('s-ask', 'j-ask', 'claude', 'open', 1, 1, 1),
                      ('s-perm', 'j-perm', 'claude', 'open', 1, 1, 1);
             INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('h-run', 's-run', 'j-run', 1, 'running', 'initial', 2, 2),
                      ('h-task', 's-task', 'j-task', 1, 'pending', 'initial', 2, 2),
                      ('h-ask', 's-ask', 'j-ask', 1, 'yielded', 'initial', 2, 2),
                      ('h-perm', 's-perm', 'j-perm', 1, 'complete', 'initial', 2, 2);
             UPDATE jobs SET current_turn_id = 'h' || substr(id, 2);
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at, start_mode)
               VALUES ('r-ask', 'p', 'j-ask', 'live', 1, 1, 'resume'),
                      ('r-perm', 'p', 'j-perm', 'live', 1, 1, 'resume');
             INSERT INTO prompts (id, run_id, questions, created_at, turn_id, job_id)
               VALUES ('q-ask', 'r-ask', '[]', 1, 'h-ask', 'j-ask');
             INSERT INTO permission_requests (id, run_id, tool_use_id, tool_name, tool_input, status, created_at)
               VALUES ('pr-perm', 'r-perm', 'u-perm', 'Bash', '{}', 'pending', 1);",
        )
        .await
        .unwrap();
        let rows =
            |each: &dyn Fn(usize) -> String| (0..history).map(each).collect::<Vec<_>>().join(",");
        if history > 0 {
            db.execute_script(format!(
                "INSERT INTO jobs (id, thread_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                   VALUES {};
                 INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                   VALUES {};
                 INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
                   VALUES {};
                 INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at, start_mode)
                   VALUES {};
                 INSERT INTO prompts (id, run_id, questions, response, withdrawn_at, created_at, turn_id, job_id)
                   VALUES {};
                 INSERT INTO permission_requests (id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at)
                   VALUES {};",
                rows(&|n| format!("('old{n}', 't', 'p', 'thread', 'complete', 1, 1, 'thread')")),
                rows(&|n| format!("('so{n}', 'old{n}', 'claude', 'closed', 1, 1, 1)")),
                (0..history)
                    .flat_map(|n| {
                        ["complete", "interrupted", "yielded", "failed", "cancelled"]
                            .iter()
                            .enumerate()
                            .map(move |(k, state)| {
                                format!("('to{n}-{k}', 'so{n}', 'old{n}', {k}, '{state}', 'initial', {k}, {k})")
                            })
                    })
                    .collect::<Vec<_>>()
                    .join(","),
                rows(&|n| format!("('ro{n}', 'p', 'old{n}', 'complete', 1, 1, 'resume')")),
                (0..history)
                    .flat_map(|n| {
                        [
                            format!("('qa{n}', 'ro{n}', '[]', '{{}}', NULL, 1, 'to{n}-2', 'old{n}')"),
                            format!("('qw{n}', 'ro{n}', '[]', NULL, 1, 1, 'to{n}-2', 'old{n}')"),
                        ]
                    })
                    .collect::<Vec<_>>()
                    .join(","),
                rows(&|n| format!("('po{n}', 'ro{n}', 'old{n}', 'u{n}', 'Bash', '{{}}', 'allowed', 1)")),
            ))
            .await
            .unwrap();
        }
        db
    }

    async fn census(db: &LocalDb) -> Vec<serde_json::Value> {
        super::live_agent_census_db(db)
            .await
            .unwrap()
            .iter()
            .map(|entry| serde_json::to_value(entry).unwrap())
            .collect()
    }

    /// Every table access is a seek bounded by the live set: live turns through
    /// `idx_turns_live`, open prompts through `idx_prompts_open`, pending
    /// permissions through the status index, and everything else by primary
    /// key. The only scans left are of the materialized live-set CTEs and the
    /// bound project list, so the census's cost does not grow with history.
    #[tokio::test]
    async fn the_census_seeks_only_the_live_set() {
        let db = test_db().await;
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {}", super::live_agent_census_sql()),
                params!["[\"p\"]"],
                |row| row.text(3),
            )
            .await
            .unwrap();
        let joined = plan.join("\n");
        assert!(
            joined.contains("SEARCH turns USING COVERING INDEX idx_turns_live"),
            "{joined}"
        );
        assert!(
            joined.contains("SCAN prompts USING INDEX idx_prompts_open"),
            "{joined}"
        );
        assert!(
            joined.contains("SEARCH pr USING INDEX idx_permission_requests_status"),
            "{joined}"
        );
        let live_set_scans = [
            "SCAN json_each",
            "SCAN prompts USING INDEX idx_prompts_open",
            "SCAN open_prompts",
            "SCAN open_prompts AS op",
            "SCAN pending_permissions",
            "SCAN candidate_ids AS c",
            "SCAN activity",
            "SCAN homes",
        ];
        for step in &plan {
            assert!(
                !step.starts_with("SCAN ") || live_set_scans.contains(&step.as_str()),
                "census scans beyond its live set: {step}\n{joined}"
            );
        }
    }

    /// A row that leaves the live set leaves its partial index too. The live-turn
    /// branch reads `idx_turns_live` alone, so a stale entry would report a
    /// finished agent as live with no table read to contradict it. Each update
    /// is applied to an indexed and an index-free database, which must agree.
    #[tokio::test]
    async fn rows_leaving_and_reentering_the_live_set_move_the_census() {
        let indexed = census_fixture(0).await;
        let plain = census_fixture(0).await;
        plain
            .execute_batch("DROP INDEX idx_turns_live; DROP INDEX idx_prompts_open;")
            .await
            .unwrap();
        async fn step(indexed: &LocalDb, plain: &LocalDb, sql: &str) -> Vec<String> {
            for db in [indexed, plain] {
                db.execute_script(sql.to_string()).await.unwrap();
            }
            let rows = census(indexed).await;
            assert_eq!(rows, census(plain).await, "after {sql}");
            rows.iter()
                .map(|row| row["jobId"].as_str().unwrap().to_string())
                .collect()
        }

        assert_eq!(
            step(
                &indexed,
                &plain,
                "UPDATE turns SET state = 'complete' WHERE id IN ('h-run', 'h-task')"
            )
            .await,
            ["j-ask", "j-perm"]
        );
        assert_eq!(
            step(
                &indexed,
                &plain,
                "UPDATE prompts SET response = '{}' WHERE id = 'q-ask'"
            )
            .await,
            ["j-perm"]
        );
        assert_eq!(
            step(
                &indexed,
                &plain,
                "INSERT INTO prompts (id, run_id, questions, created_at, turn_id, job_id)
                   VALUES ('q-again', 'r-ask', '[]', 2, 'h-ask', 'j-ask')"
            )
            .await,
            ["j-ask", "j-perm"]
        );
        assert_eq!(
            step(
                &indexed,
                &plain,
                "UPDATE prompts SET withdrawn_at = 3 WHERE id = 'q-again'"
            )
            .await,
            ["j-perm"]
        );
        assert_eq!(
            step(
                &indexed,
                &plain,
                "UPDATE turns SET state = 'running' WHERE id IN ('h-ask', 'h-task')"
            )
            .await,
            ["j-ask", "j-perm", "j-task"]
        );
        assert_eq!(
            step(
                &indexed,
                &plain,
                "UPDATE prompts SET withdrawn_at = NULL WHERE id = 'q-again'"
            )
            .await,
            ["j-ask", "j-perm", "j-task"]
        );
        let activity = census(&indexed).await;
        assert_eq!(activity[0]["activity"], "awaitingInput", "{activity:#?}");
    }

    /// Resolved history beside the live set changes no census row, and neither
    /// does dropping the live-set indexes: the plan is the only thing they move.
    #[tokio::test]
    async fn resolved_history_and_the_live_indexes_leave_the_census_unchanged() {
        let live_only = census(&census_fixture(0).await).await;
        let uris: Vec<_> = live_only
            .iter()
            .map(|row| {
                (
                    row["uri"].as_str().unwrap(),
                    row["activity"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            uris,
            vec![
                ("cairn://p/cairn/run", "awaitingInput"),
                ("cairn://p/cairn/run", "awaitingInput"),
                ("cairn://p/cairn/run", "running"),
                ("cairn://p/cairn/run/task/scout", "running"),
            ],
            "{live_only:#?}"
        );

        let db = census_fixture(400).await;
        let with_history = census(&db).await;
        assert_eq!(with_history, live_only);

        db.execute_batch("DROP INDEX idx_turns_live; DROP INDEX idx_prompts_open;")
            .await
            .unwrap();
        assert_eq!(census(&db).await, with_history);
    }

    /// Before/after issue wire encoding and SQL plans against an admitted clone.
    ///
    /// Never point `CAIRN_MEASURE_DB` at a live file or an unmonitored clone.
    /// Production clones require the reviewed issue-projection route of
    /// scripts/db-census-window.ts, documented in docs/database.md. Prebuild the
    /// exact test binary before capture; the wrapper supplies CAIRN_MEASURE_DB.
    /// A direct invocation is only for synthetic data or an explicitly approved
    /// operator-run app-quit copy:
    ///
    /// ```text
    /// CAIRN_MEASURE_DB=$TMPDIR/clone/cairn.db \
    ///   cargo test -p cairn-core --features test-utils --lib projection_cost_on_a_database_clone -- --ignored --nocapture
    /// ```
    ///
    /// Prices the previous full-list wire shape and the head, older-200 and
    /// ids-100 pages with resolved authors, plus SQL timings and query plans.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "measurement against an external database; set CAIRN_MEASURE_DB"]
    async fn projection_cost_on_a_database_clone() {
        let Ok(path) = std::env::var("CAIRN_MEASURE_DB") else {
            println!("CAIRN_MEASURE_DB is not set; nothing to measure");
            return;
        };
        let db = LocalDb::open(&path).await.unwrap();
        let projects = db
            .query_all(
                "SELECT p.id, p.key, (SELECT COUNT(*) FROM issues i WHERE i.project_id = p.id)
                 FROM projects p ORDER BY 3 DESC",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        for (project_id, key, issue_count) in projects {
            if issue_count == 0 {
                continue;
            }
            println!("project={key} id={project_id} issues={issue_count}");
            crate::issues::crud::measure_list_pages(&db, &project_id).await;
        }
    }
}
