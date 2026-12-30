pub use cairn_db::lineage::home_uri_for_job;
pub use cairn_db::lineage::home_uri_for_job_conn;

use std::collections::HashMap;

use crate::storage::{DbError, LocalDb, RowExt};
use cairn_db::db_records::{db_job_from_row, DbJob, JOB_COLUMNS};
use cairn_db::error::CairnError;
use cairn_db::models::{ExecutionSnapshot, Job, RecipeNode, RecipeSnapshot, Turn};
use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::storage::address_lookup;
use cairn_db::turso::{params, Value};
use serde::Serialize;

pub async fn job_id_for_run(db: &LocalDb, run_id: &str) -> Option<String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                    params![run_id.as_str()],
                )
                .await?;
            crate::storage::next_opt_text(&mut rows, 0).await
        })
    })
    .await
    .ok()
    .flatten()
}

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

pub async fn active_agent_job_ids_for_issue(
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

pub async fn latest_run_id_for_job(db: &LocalDb, job_id: &str) -> Option<String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    concat!(
                        "SELECT r.id FROM runs r WHERE r.job_id = ?1 AND NOT ",
                        cairn_db::primer_run_sql!("r"),
                        " ORDER BY r.created_at DESC LIMIT 1"
                    ),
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

pub enum PendingDispatch<'a> {
    Delegated,
    AfterParent(&'a str),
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

pub const PREPARING_DESCRIPTION: &str =
    "preparing: claimed and setting up its branch and worktree; no run yet.";

pub fn claim_predates_boot(status: &str, started_at: Option<i64>, boot_at: i64) -> bool {
    status == "running" && started_at.is_some_and(|claimed| claimed < boot_at)
}

pub const NEVER_LAUNCHED_DESCRIPTION: &str = "not launched: claimed to start before Cairn last restarted, and the restart cut its launch before any run existed. Startup recovery returns such a claim to pending and starts it; if it still reads this way, file a new execution on the issue to supersede it.";

fn address_root_predicate(alias: &str) -> String {
    format!("({alias}.parent_job_id IS NULL OR {alias}.agent_config_id = 'workflow')")
}

pub async fn job_id_for_node_coordinate_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> Result<Option<String>, DbError> {
    let mut generations = task_name.map(cairn_uri::task_path_segments);
    let task_name = generations.as_mut().and_then(Iterator::next);
    let later: Vec<&str> = generations.into_iter().flatten().collect();
    if let cairn_uri::NodeAddress::Thread { home } =
        cairn_uri::NodeAddress::new(number, exec_seq, node_id)
    {
        return match task_name {
            None => {
                crate::threads::address::session_job_id_by_home_conn(conn, project_key, &home).await
            }
            Some(task) => {
                let first = crate::threads::address::task_job_id_by_home_conn(
                    conn,
                    project_key,
                    &home,
                    task,
                )
                .await?;
                descend_task_path(conn, first, &later).await
            }
        };
    }

    let node = address_lookup::issue_node_job_id(
        conn,
        project_key,
        i64::from(number),
        i64::from(exec_seq),
        node_id,
    )
    .await?;
    let first = match (node, task_name) {
        (Some(node), Some(task)) => address_lookup::task_job_id(conn, &node, task).await?,
        (node, None) => node,
        (None, Some(_)) => None,
    };
    descend_task_path(conn, first, &later).await
}

async fn descend_task_path(
    conn: &cairn_db::storage::TrackedConnection,
    mut job_id: Option<String>,
    later: &[&str],
) -> Result<Option<String>, DbError> {
    for segment in later {
        let Some(parent) = job_id else {
            return Ok(None);
        };
        job_id = address_lookup::task_job_id(conn, &parent, segment).await?;
    }
    Ok(job_id)
}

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobTabs {
    available_tabs: Vec<String>,
    initial_tab: String,
}

impl JobTabs {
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

struct JobView {
    tabs: JobTabs,
    exec_seq: Option<i32>,
}

// WHY: executions.snapshot runs to hundreds of KB and reading it per job cost seconds under
// load, so it is never selected here; recipe graphs come from recipe_graphs_sql.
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

// WHY: the recipe graph is a few KB of a snapshot well over 100 KB, so only $.recipe is extracted.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum NodeActivity {
    Idle,
    Running,
    AwaitingInput,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeStatusIndicator {
    job_id: String,
    activity: NodeActivity,
    head_turn: Option<Turn>,
}

// WHY: an ask_user or permission wait yields the head turn, so a pending prompt or permission
// wins whatever state the head turn reads.
fn derive_node_activity(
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

pub const JOB_HEAD_JOIN_SQL: &str = concat!(
    "LEFT JOIN turns ht ON ht.id = ",
    cairn_db::job_head_turn_id_sql!()
);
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
        cairn_db::db_records::turn_from_row,
    )
    .await
}

const JOB_PENDING_PROMPT_SQL: &str = "EXISTS (
    SELECT 1 FROM prompts p WHERE p.turn_id = j.current_turn_id
    AND p.response IS NULL AND p.withdrawn_at IS NULL
)";
macro_rules! job_pending_permission_sql {
    () => {
        concat!(
            "EXISTS (SELECT 1 FROM permission_requests pr LEFT JOIN runs r ON pr.run_id = r.id
             WHERE COALESCE(pr.job_id, r.job_id) = j.id AND ",
            cairn_db::pending_permission_sql!(),
            ")"
        )
    };
}

pub const JOB_PENDING_PERMISSION_SQL: &str = job_pending_permission_sql!();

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

// WHY: ancestors are walked without a status filter, because a live child keeps its canonical
// coordinates under a terminal parent.
pub fn live_agent_census_sql() -> String {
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
             WHERE {pending_permission}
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
         ORDER BY p.id, j.id",
        pending_permission = cairn_db::pending_permission_sql!(),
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
                    Some(cairn_db::db_records::turn_from_row(&row)?)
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

pub async fn thread_status_for_project(
    dbs: &crate::db::DbState,
    project_id: &str,
) -> Result<Vec<ThreadStatusIndicator>, CairnError> {
    let db = crate::routing::owning_db_for_project(dbs, project_id)
        .await
        .map_err(|error| CairnError::Internal(error.to_string()))?;
    thread_status_indicators(&db, &dbs.local, project_id).await
}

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RootThreadStatusIndicator {
    project_id: String,
    #[serde(flatten)]
    status: ThreadStatusIndicator,
}

fn root_thread_rows_sql() -> String {
    format!(
        "SELECT t.id, p.id, p.key, rp.unread_count,
                MAX(COALESCE(rp.latest_event_rowid, 0), COALESCE(rp.acknowledged_event_rowid, 0)),
                (SELECT COUNT(*) FROM tenets tn
                  WHERE tn.project_id = p.id AND tn.status = 'proposed'
                    AND tn.proposing_thread_id = t.id)
           FROM projects p
           JOIN threads t ON t.project_id = p.id AND {root}
           LEFT JOIN thread_read_positions rp ON rp.thread_id = t.id
          ORDER BY p.id",
        root = cairn_db::lineage::root_thread_shape()
    )
}

// WHY: without a project the index is walked whole, but it is partial and holds only live jobs, so
// the cost follows running work rather than the number of projects.
fn root_live_activity_sql() -> String {
    use cairn_db::stored_status::jobs::{SIDEBAR_ACTIVITY_RANK_SQL, SIDEBAR_LIVE_SQL};
    format!(
        "SELECT thread_id, MAX({SIDEBAR_ACTIVITY_RANK_SQL}),
                MAX(CASE WHEN open_questions > 0 THEN 1 ELSE 0 END),
                MAX(CASE WHEN open_permissions > 0 THEN 1 ELSE 0 END)
           FROM jobs INDEXED BY idx_jobs_sidebar_live
          WHERE thread_id IS NOT NULL AND {SIDEBAR_LIVE_SQL}
          GROUP BY thread_id"
    )
}

pub async fn root_thread_status(
    dbs: &crate::db::DbState,
) -> Result<Vec<RootThreadStatusIndicator>, CairnError> {
    root_thread_status_indicators(&dbs.local, &dbs.local).await
}

async fn root_thread_status_indicators(
    db: &LocalDb,
    private_db: &LocalDb,
) -> Result<Vec<RootThreadStatusIndicator>, CairnError> {
    let pending = pending_requests_by_owner(private_db).await?;
    db.read(|conn| {
        let pending = pending.clone();
        Box::pin(async move {
            let mut live = HashMap::new();
            let mut rows = conn.query(root_live_activity_sql(), ()).await?;
            while let Some(row) = rows.next().await? {
                live.insert(row.text(0)?, ThreadLiveActivity::from_row(&row)?);
            }
            drop(rows);
            let root = cairn_uri::thread_name::ROOT_THREAD_NAME;
            let mut rows = conn.query(root_thread_rows_sql(), ()).await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                let thread_id = row.text(0)?;
                let activity = live.get(&thread_id);
                let uri =
                    cairn_uri::build_thread_uri(&row.text(2)?, &cairn_uri::ThreadHome::top(root));
                out.push(RootThreadStatusIndicator {
                    project_id: row.text(1)?,
                    status: ThreadStatusIndicator {
                        activity: activity.map_or(NodeActivity::Idle, |live| live.activity),
                        awaiting_question: activity
                            .is_some_and(ThreadLiveActivity::awaiting_question),
                        unread_count: row.opt_i64(3)?.unwrap_or(0).min(UNREAD_COUNT_CAP),
                        latest_event_rowid: row.opt_i64(4)?.unwrap_or(0),
                        pending_tenet_count: row.i64(5)?,
                        pending_request_count: pending.get(&uri).copied().unwrap_or_default(),
                        thread_id,
                    },
                });
            }
            Ok::<_, DbError>(out)
        })
    })
    .await
    .map_err(CairnError::from)
}

async fn pending_requests_by_owner(
    private_db: &LocalDb,
) -> Result<HashMap<String, i64>, CairnError> {
    private_db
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
                    *counts
                        .entry(cairn_uri::canonical_home(&row.text(0)?))
                        .or_default() += row.i64(1)?;
                }
                Ok::<_, DbError>(counts)
            })
        })
        .await
        .map_err(CairnError::from)
}

async fn thread_pending_request_counts(
    db: &LocalDb,
    private_db: &LocalDb,
    project_id: &str,
) -> Result<HashMap<String, i64>, CairnError> {
    let pending = pending_requests_by_owner(private_db).await?;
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadStatusIndicator {
    thread_id: String,
    activity: NodeActivity,
    awaiting_question: bool,
    unread_count: i64,
    latest_event_rowid: i64,
    pending_tenet_count: i64,
    pending_request_count: i64,
}

fn activity_of_rank(rank: i64) -> NodeActivity {
    match rank {
        2 => NodeActivity::AwaitingInput,
        1 => NodeActivity::Running,
        _ => NodeActivity::Idle,
    }
}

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

#[derive(Debug, Clone, Copy)]
struct ThreadLiveActivity {
    activity: NodeActivity,
    open_question: bool,
    open_permission: bool,
}

impl ThreadLiveActivity {
    fn from_row(row: &cairn_db::turso::Row) -> Result<Self, DbError> {
        Ok(Self {
            activity: activity_of_rank(row.i64(1)?),
            open_question: row.i64(2)? != 0,
            open_permission: row.i64(3)? != 0,
        })
    }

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
                by_thread.insert(row.text(0)?, ThreadLiveActivity::from_row(&row)?);
            }
            Ok::<_, DbError>(by_thread)
        })
    })
    .await
    .map_err(CairnError::from)
}

// WHY: the badge renders `99+` at this value, so the cap matches the renderer's threshold.
const UNREAD_COUNT_CAP: i64 = 100;

#[cfg(any(test, feature = "test-utils"))]
const UNREAD_EVENT_SHAPE: &str = "e.parent_tool_use_id IS NULL";

// WHY: Turso ignores a rowid range as a seek bound, and hoisting the ordering above the
// sessions join materializes a sorter, so each session's newest entries are reached by
// ordering down its index inside a correlated subquery. Per-session counts are summed, not
// capped, because the cap applies to the thread total.
#[cfg(any(test, feature = "test-utils"))]
fn thread_unread_rows_sql() -> String {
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
        session = cairn_db::lineage::SESSION_JOB_SHAPE
    )
}

const THREAD_UNREAD_STORED_SQL: &str = "SELECT t.id, rp.unread_count,
        MAX(COALESCE(rp.latest_event_rowid, 0), COALESCE(rp.acknowledged_event_rowid, 0))
   FROM threads t
   LEFT JOIN thread_read_positions rp ON rp.thread_id = t.id
  WHERE t.project_id = ?1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ThreadUnread {
    pub count: i64,
    pub latest_event_rowid: i64,
}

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

const THREAD_PENDING_TENETS_SQL: &str = "SELECT tn.proposing_thread_id, COUNT(*)
   FROM tenets tn
  WHERE tn.project_id = ?1 AND tn.status = 'proposed'
  GROUP BY tn.proposing_thread_id";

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

// WHY: through_rowid has no default: falling back to the newest row at write time would mark
// read entries the operator was never shown.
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueAgentRef {
    job_id: String,
    node_name: Option<String>,
    agent_config_id: Option<String>,
    activity: NodeActivity,
    activity_updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuePrIndicator {
    pr_number: Option<i64>,
    pr_url: Option<String>,
    status: String,
    github_state: Option<String>,
    review_decision: Option<String>,
    mergeable: Option<String>,
    checks_status: Option<String>,
    is_local: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueStatusIndicator {
    issue_id: String,
    activity: NodeActivity,
    agents: Vec<IssueAgentRef>,
    pr: Option<IssuePrIndicator>,
    checks_running: bool,
    artifact_waiting: bool,
}

const ISSUE_ROWS_SQL: &str = "SELECT i.id, e.awaiting_artifacts,
        m.id, m.github_pr_number, m.github_pr_url, m.status, m.github_state,
        m.github_review, m.github_mergeable, m.checks_status, m.is_local
   FROM issues i INDEXED BY idx_issues_project_status
   LEFT JOIN executions e ON e.issue_id = i.id AND e.lifecycle = 'canonical'
   LEFT JOIN merge_requests m ON m.id = e.current_pr_id
  WHERE i.project_id = ?1 AND i.status IN ('active', 'waiting')";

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

pub async fn issue_status_for_project(
    dbs: &crate::db::DbState,
    project_id: &str,
) -> Result<Vec<IssueStatusIndicator>, CairnError> {
    let db = crate::routing::owning_db_for_project(dbs, project_id)
        .await
        .map_err(|error| CairnError::Internal(error.to_string()))?;
    issue_status_indicators(&db, project_id).await
}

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

#[cfg(any(test, feature = "test-utils"))]
pub mod sidebar_oracle {
    use super::*;
    use std::collections::BTreeMap;

    const THREAD_STATUS_ROWS_SQL: &str = concat!(
        "SELECT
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
            ",
        job_pending_permission_sql!(),
        " AS has_pending_permission
       FROM threads t
       LEFT JOIN jobs j ON j.thread_id = t.id
      WHERE t.project_id = ?1"
    );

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

    const ISSUE_STATUS_JOB_ROWS_SQL: &str = concat!(
        "SELECT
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
        ",
        job_pending_permission_sql!(),
        " AS has_pending_permission,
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
       )"
    );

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

    pub(crate) fn without_times(mut indicator: IssueStatusIndicator) -> IssueStatusIndicator {
        for agent in &mut indicator.agents {
            agent.activity_updated_at = 0;
        }
        indicator.agents.sort_by(|a, b| a.job_id.cmp(&b.job_id));
        indicator
    }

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

    pub async fn assert_issue_status_is_derived(db: &LocalDb, project_id: &str, step: &str) {
        assert_eq!(
            stored_issue_status(db, project_id).await,
            issue_status(db, project_id).await,
            "issue status after {step}"
        );
    }

    pub async fn assert_thread_status_is_derived(db: &LocalDb, project_id: &str, step: &str) {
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
        assert_eq!(head.state, cairn_db::models::TurnState::Running);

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

    #[tokio::test]
    async fn one_read_answers_every_projects_root_thread_as_its_own_rollup_does() {
        let db = stored_threads_fixture().await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('bare', 'default', 'B', 'bare', '/tmp/b', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('root-p', 'p', 'root', 'active', 'none', 1, 1),
                      ('root-q', 'q', 'root', 'active', 'none', 1, 1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, status, created_at, updated_at, uri_segment)
               VALUES ('j-root-p', 'root-p', 'p', 'thread', 'running', 1, 1, 'thread');
             UPDATE jobs SET open_questions = 1 WHERE id = 'j-root-p';
             INSERT INTO thread_read_positions
                    (thread_id, acknowledged_event_rowid, updated_at, unread_count, latest_event_rowid)
               VALUES ('root-q', 10, 1, 3, 90);",
        )
        .await
        .unwrap();
        let before = db.read_statement_count();
        let roots = super::root_thread_status_indicators(&db, &db)
            .await
            .unwrap();
        assert_eq!(db.read_statement_count() - before, 3);
        assert_eq!(
            roots
                .iter()
                .map(|root| (root.project_id.as_str(), root.status.thread_id.as_str()))
                .collect::<Vec<_>>(),
            vec![("p", "root-p"), ("q", "root-q")]
        );
        for root in &roots {
            let project = super::thread_status_indicators(&db, &db, &root.project_id)
                .await
                .unwrap();
            assert!(project.contains(&root.status), "{root:?}");
        }
        assert_eq!(roots[0].status.activity, NodeActivity::AwaitingInput);
        assert_eq!(roots[1].status.unread_count, 3);
        let wire = serde_json::to_value(&roots[1]).unwrap();
        assert_eq!(wire["projectId"], "q");
        assert_eq!(wire["unreadCount"], 3);
    }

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

    // WHY: a caught-up thread has nothing above its watermark, so a watermark filter never stops
    // early; production is mostly caught up, so both regimes are seeded.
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

    #[tokio::test]
    #[ignore = "measurement, not an assertion; wall-clock thresholds flake in CI; run with --ignored --nocapture"]
    async fn census_cost_at_production_scale() {
        for caught_up in [true, false] {
            for events_per_thread in [500usize, 1000, 2000] {
                let db = census_fixture_read(30, events_per_thread, caught_up).await;
                let _warm_page_cache = (
                    thread_live_activity(&db, "p").await.unwrap(),
                    thread_unread_counts(&db, "p").await.unwrap(),
                );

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

    // WHY: the live-turn branch reads idx_turns_live alone, so a stale index entry would report a
    // finished agent as live with no table read to contradict it.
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
                ("cairn://p/cairn/t/run", "awaitingInput"),
                ("cairn://p/cairn/t/run", "awaitingInput"),
                ("cairn://p/cairn/t/run", "running"),
                ("cairn://p/cairn/t/run/task/scout", "running"),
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
}
