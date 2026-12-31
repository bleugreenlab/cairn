use super::*;
use crate::db_records::{load_live_job_by_execution_node_conn, load_live_node_jobs, LiveNodeJob};
use cairn_db::storage::{QueryConn, TrackedConnection};
use std::borrow::Cow;

use cairn_workflow_core::job::job_ready;
use cairn_workflow_core::readiness::{
    can_inherit_failure, classify_dependency, impossible_nodes, never_fails, node_requirements,
    propagation_candidates, Dependency, DependencyFacts, EdgeView, NodeView, Readiness,
    Requirement,
};

pub(super) fn edge_views(edges: &[DbRecipeEdge]) -> Vec<EdgeView<'_>> {
    edges
        .iter()
        .map(|edge| EdgeView {
            source: &edge.source_node_id,
            target: &edge.target_node_id,
            edge_type: &edge.edge_type,
            source_handle: &edge.source_handle,
            target_handle: &edge.target_handle,
        })
        .collect()
}

pub(super) fn node_view<'a>(
    node_map: &HashMap<&str, &'a DbRecipeNode>,
    id: &str,
) -> Option<NodeView<'a>> {
    node_map.get(id).map(|node| NodeView {
        kind: &node.node_type,
        config: node.config.as_deref(),
    })
}

async fn condition_routed_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    source: &str,
    port: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT result_port
             FROM condition_evaluations
             WHERE execution_id = ?1 AND recipe_node_id = ?2 AND outcome = 'routed'
             ORDER BY evaluated_at DESC, rowid DESC
             LIMIT 1",
            params![execution_id, source],
        )
        .await?;
    let result_port = crate::storage::next_text(&mut rows, 0).await?;
    Ok(result_port.as_deref() == Some(port))
}

pub async fn is_action_node_ready_with_snapshot_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    node_id: &str,
    all_edges: &[DbRecipeEdge],
    node_map: &HashMap<&str, &DbRecipeNode>,
) -> DbResult<bool> {
    NodeReadiness::point(conn, execution_id)
        .is_ready(node_id, all_edges, node_map)
        .await
}

pub(super) struct NodeReadiness<'a> {
    pub(super) conn: &'a TrackedConnection,
    pub(super) execution_id: &'a str,
    jobs: Option<HashMap<String, LiveNodeJob>>,
    loaded: Option<&'a LoadedNodeFacts>,
}

#[derive(Default)]
pub(super) struct LoadedNodeFacts {
    pub(super) complete_actions: HashSet<String>,
    pub(super) routed_ports: HashMap<String, String>,
    pub(super) fired_ports: HashSet<(String, String)>,
    pub(super) jobs: HashMap<String, LiveNodeJob>,
    pub(super) submitted: HashSet<(String, String)>,
    pub(super) confirmed: HashSet<(String, String)>,
}

impl LoadedNodeFacts {
    fn meets(&self, requirement: &Requirement<'_>) -> bool {
        let has = |outputs: &HashSet<(String, String)>, node: &str, name: &str| {
            self.jobs
                .get(node)
                .is_some_and(|job| outputs.contains(&(job.id.clone(), name.to_string())))
        };
        match requirement {
            Requirement::ActionComplete { source } => self.complete_actions.contains(*source),
            Requirement::ConditionRouted { source, port } => {
                self.routed_ports.get(*source).map(String::as_str) == Some(*port)
            }
            Requirement::PublicationConfirmed { source, input } => {
                has(&self.confirmed, source, input)
            }
            Requirement::ArtifactSubmitted { producer, name } => {
                has(&self.submitted, producer, name)
            }
            Requirement::PrPortFired { source, port } => self
                .fired_ports
                .contains(&(source.to_string(), port.to_string())),
            Requirement::JobComplete { source } => self
                .jobs
                .get(*source)
                .is_some_and(|job| job.status == "complete"),
        }
    }
}

impl<'a> NodeReadiness<'a> {
    pub(super) fn point(conn: &'a TrackedConnection, execution_id: &'a str) -> Self {
        Self {
            conn,
            execution_id,
            jobs: None,
            loaded: None,
        }
    }

    pub(super) fn loaded(
        conn: &'a TrackedConnection,
        execution_id: &'a str,
        facts: &'a LoadedNodeFacts,
    ) -> Self {
        Self {
            loaded: Some(facts),
            ..Self::point(conn, execution_id)
        }
    }

    async fn analysis(conn: &'a TrackedConnection, execution_id: &'a str) -> DbResult<Self> {
        let jobs = load_live_node_jobs(conn, execution_id).await?;
        Ok(Self {
            conn,
            execution_id,
            jobs: Some(jobs),
            loaded: None,
        })
    }

    async fn job(&self, node_id: &str) -> DbResult<Option<Cow<'_, LiveNodeJob>>> {
        if let Some(jobs) = &self.jobs {
            return Ok(jobs.get(node_id).map(Cow::Borrowed));
        }
        Ok(
            load_live_job_by_execution_node_conn(self.conn, self.execution_id, node_id)
                .await?
                .map(|job| {
                    Cow::Owned(LiveNodeJob {
                        id: job.id,
                        status: job.status,
                    })
                }),
        )
    }

    pub(super) async fn is_ready(
        &self,
        node_id: &str,
        all_edges: &[DbRecipeEdge],
        node_map: &HashMap<&str, &DbRecipeNode>,
    ) -> DbResult<bool> {
        let edges = edge_views(all_edges);
        let requirements = match node_requirements(node_id, &edges, |id| node_view(node_map, id)) {
            Readiness::Ready => return Ok(true),
            Readiness::NotReady => return Ok(false),
            Readiness::Requires(requirements) => requirements,
        };
        for requirement in &requirements {
            if !self.requirement_met(requirement).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn requirement_met(&self, requirement: &Requirement<'_>) -> DbResult<bool> {
        if let Some(facts) = self.loaded {
            return Ok(facts.meets(requirement));
        }
        let conn = self.conn;
        let execution_id = self.execution_id;
        match requirement {
            Requirement::ActionComplete { source } => Ok(conn
                .query_first_row(
                    "SELECT 1
                 FROM action_runs
                 WHERE execution_id = ?1
                   AND recipe_node_id = ?2
                   AND status = 'complete'
                 LIMIT 1",
                    params![execution_id, *source],
                )
                .await?
                .is_some()),
            Requirement::ConditionRouted { source, port } => {
                condition_routed_conn(conn, execution_id, source, port).await
            }
            Requirement::PublicationConfirmed { source, input } => {
                let Some(job) = self.job(source).await? else {
                    return Ok(false);
                };
                Ok(conn
                    .query_first_row(
                        "SELECT 1 FROM artifacts INDEXED BY idx_artifacts_job_review
                     WHERE job_id = ?1 AND output_name = ?2 AND confirmed = 1
                     LIMIT 1",
                        params![job.id.as_str(), input.as_str()],
                    )
                    .await?
                    .is_some())
            }
            Requirement::ArtifactSubmitted { producer, name } => {
                let Some(job) = self.job(producer).await? else {
                    return Ok(false);
                };
                Ok(conn
                    .query_first_row(
                        "SELECT 1 FROM artifacts WHERE job_id = ?1 AND output_name = ?2 LIMIT 1",
                        params![job.id.as_str(), name.as_str()],
                    )
                    .await?
                    .is_some())
            }
            Requirement::PrPortFired { source, port } => {
                crate::ports::pr_node_port_fired_conn(conn, execution_id, source, port).await
            }
            Requirement::JobComplete { source } => Ok(matches!(
                self.job(source).await?,
                Some(job) if job.status == "complete"
            )),
        }
    }
}

pub(super) struct DependencyFailureAnalysis {
    pub impossible_nodes: HashSet<String>,
    pub has_unprojected_failure: bool,
}

pub(super) async fn dependency_impossible_nodes(
    conn: &TrackedConnection,
    execution_id: &str,
    snapshot: &ExecutionSnapshot,
    claimed_job_ids: &HashSet<String>,
) -> DbResult<HashSet<String>> {
    Ok(
        dependency_failure_analysis_conn(conn, execution_id, snapshot, claimed_job_ids)
            .await?
            .impossible_nodes,
    )
}

pub(super) fn any_can_inherit_failure(
    snapshot: &ExecutionSnapshot,
    node_ids: &HashSet<String>,
) -> bool {
    let nodes = snapshot_nodes_to_db(snapshot);
    let edges = snapshot_edges_to_db(snapshot);
    let node_map = node_map(&nodes);
    let views = edge_views(&edges);
    node_ids
        .iter()
        .any(|target| can_inherit_failure(target, &views, |id| node_view(&node_map, id)))
}

pub(super) async fn dependency_failure_analysis_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    snapshot: &ExecutionSnapshot,
    claimed_job_ids: &HashSet<String>,
) -> DbResult<DependencyFailureAnalysis> {
    let nodes = snapshot_nodes_to_db(snapshot);
    let edges = snapshot_edges_to_db(snapshot);
    let node_map = node_map(&nodes);
    let mut protected = HashSet::new();
    let mut failed = HashSet::new();
    let mut unprojected_failures = HashSet::new();
    let readiness = NodeReadiness::analysis(conn, execution_id).await?;

    for node in &nodes {
        let Some(job) = readiness.job(&node.id).await? else {
            continue;
        };
        let node_id = node.id.clone();
        let job_id = &job.id;
        if claimed_job_ids.contains(job_id) {
            protected.insert(node_id.clone());
        }
        let turn = super::recompute::turn_facts(conn, job_id).await?;
        let latest_run = conn
            .query_first_row(
                "SELECT status, exit_reason FROM runs WHERE job_id = ?1
             ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (job_id.as_str(),),
            )
            .await?;
        let run_status = latest_run
            .as_ref()
            .map(|row| row.opt_text(0))
            .transpose()?
            .flatten();
        let run_stopped = latest_run
            .as_ref()
            .map(|row| row.opt_text(1))
            .transpose()?
            .flatten()
            .as_deref()
            == Some("user_stop");
        let work_stopped = conn
            .query_first_row(
                "SELECT COALESCE(t.end_reason, '') = 'user_stop'
                    OR COALESCE(r.exit_reason, '') = 'user_stop'
             FROM turns t LEFT JOIN runs r ON r.id = t.run_id
             WHERE t.job_id = ?1
             ORDER BY t.created_at DESC, t.sequence DESC LIMIT 1",
                (job_id.as_str(),),
            )
            .await?
            .map(|row| row.i64(0))
            .transpose()?
            .unwrap_or(0)
            != 0;
        let active_run = conn
            .query_first_row(
                "SELECT 1 FROM runs WHERE job_id = ?1 AND status IN ('starting', 'live') LIMIT 1",
                (job_id.as_str(),),
            )
            .await?
            .is_some();
        let completed_work_failed = if turn.work_state == Some(crate::models::TurnState::Complete) {
            super::recompute::node_failed_on_own_facts(
                &readiness, job_id, snapshot, &node_id, &edges, &node_map,
            )
            .await?
        } else {
            false
        };
        let dependency = classify_dependency(&DependencyFacts {
            work_stopped,
            completed_work_failed,
            work_state: turn.work_state.clone(),
            run_status: run_status.as_deref(),
            run_stopped,
            work_live: turn.work_live(active_run),
            job_complete: job.status == "complete",
            job_failed_projected: job.status == "failed",
        });
        match dependency {
            Dependency::Protected => {
                protected.insert(node_id);
            }
            Dependency::Failed { unprojected } => {
                failed.insert(node_id.clone());
                if unprojected {
                    unprojected_failures.insert(node_id);
                }
            }
            Dependency::Neutral => {}
        }
    }

    let mut rows = conn
        .query(
            "SELECT recipe_node_id, status FROM action_runs
         WHERE execution_id = ?1 ORDER BY created_at DESC, rowid DESC",
            (execution_id,),
        )
        .await?;
    let mut latest_actions = HashSet::new();
    while let Some(row) = rows.next().await? {
        let node_id = row.text(0)?;
        let status = row.text(1)?;
        let latest = latest_actions.insert(node_id.clone());
        if status == "complete"
            || (latest && matches!(status.as_str(), "pending" | "running" | "blocked"))
        {
            protected.insert(node_id.clone());
        }
        if latest && status == "failed" {
            failed.insert(node_id);
        }
    }
    let mut rows = conn
        .query(
            "SELECT recipe_node_id FROM condition_evaluations
         WHERE execution_id = ?1 AND outcome = 'routed'",
            (execution_id,),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        protected.insert(row.text(0)?);
    }
    for node in &nodes {
        if never_fails(&node.node_type) {
            protected.insert(node.id.clone());
        }
    }

    let views = edge_views(&edges);
    let node = |id: &str| node_view(&node_map, id);
    let mut blocked = HashSet::new();
    for candidate in propagation_candidates(&views, &failed, &protected, node) {
        let edge = &edges[candidate.index];
        if candidate.failed_source
            || !readiness
                .is_ready(&edge.target_node_id, std::slice::from_ref(edge), &node_map)
                .await?
        {
            blocked.insert(candidate.index);
        }
    }
    let (impossible, failed) = impossible_nodes(failed, &protected, &views, node, &blocked);
    Ok(DependencyFailureAnalysis {
        impossible_nodes: impossible,
        has_unprojected_failure: failed.iter().any(|id| unprojected_failures.contains(id)),
    })
}

pub async fn is_job_ready_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job: &DbJob,
) -> DbResult<bool> {
    let supply_held = job_supply_held_conn(conn, &job.id).await?;
    let head_cut = !supply_held && job_head_cut_conn(conn, &job.id).await?;
    let admitted = !supply_held && !head_cut;
    let issue_terminal = admitted && job_issue_terminal_conn(conn, job).await?;
    let dag_ready = admitted && !issue_terminal && job_node_ready_conn(conn, job).await?;
    Ok(job_ready(supply_held, head_cut, issue_terminal, dag_ready))
}

const REFUSED_LINKS: usize = 64;

pub async fn job_head_cut_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    Ok(!head_cut_jobs_conn(conn, &[job_id.to_string()])
        .await?
        .is_empty())
}

pub(super) async fn head_cut_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_ids: &[String],
) -> DbResult<HashSet<String>> {
    let mut walking = Vec::new();
    cairn_db::sql::each_listed_row(
        conn,
        job_ids,
        |list| {
            format!(
                "SELECT j.id, {} FROM jobs j WHERE j.id IN ({list})",
                cairn_db::job_head_turn_id_sql!()
            )
        },
        |row| {
            if let Some(turn) = row.opt_text(1)? {
                walking.push((row.text(0)?, turn));
            }
            Ok(())
        },
    )
    .await?;
    let mut cut = HashSet::new();
    for _ in 0..REFUSED_LINKS {
        if walking.is_empty() {
            break;
        }
        let turns: Vec<String> = walking.iter().map(|(_, turn)| turn.clone()).collect();
        let mut links = HashMap::new();
        cairn_db::sql::each_listed_row(
            conn,
            &turns,
            |list| {
                format!(
                    "SELECT t.id, COALESCE(t.end_reason, ''), t.predecessor_id, {}
                       FROM turns t WHERE t.id IN ({list})",
                    cairn_db::watchdog_handover::handed_over_cut_sql("t")
                )
            },
            |row| {
                links.insert(
                    row.text(0)?,
                    (row.text(1)?, row.opt_text(2)?, row.i64(3)? != 0),
                );
                Ok(())
            },
        )
        .await?;
        let mut next = Vec::new();
        for (job, turn) in walking {
            let Some((reason, predecessor, handed_over)) = links.get(&turn) else {
                continue;
            };
            match reason.parse::<cairn_domain::TurnEndReason>() {
                Ok(cairn_domain::TurnEndReason::LaunchRefused) => {
                    next.extend(predecessor.clone().map(|turn| (job, turn)));
                }
                Ok(reason) if reason.is_cut() || *handed_over => {
                    cut.insert(job);
                }
                _ => {}
            }
        }
        walking = next;
    }
    Ok(cut)
}

pub async fn job_supply_held_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    Ok(!supply_held_jobs_conn(conn, &[job_id.to_string()])
        .await?
        .is_empty())
}

pub(super) async fn supply_held_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_ids: &[String],
) -> DbResult<HashSet<String>> {
    let mut held = HashSet::new();
    cairn_db::sql::each_listed_row(
        conn,
        job_ids,
        |list| {
            format!(
                "SELECT j.id FROM jobs j WHERE j.id IN ({list}) AND {}",
                cairn_db::job_held_sql!()
            )
        },
        |row| {
            held.insert(row.text(0)?);
            Ok(())
        },
    )
    .await?;
    Ok(held)
}

pub async fn is_job_dag_ready_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job: &DbJob,
) -> DbResult<bool> {
    let issue_terminal = job_issue_terminal_conn(conn, job).await?;
    let dag_ready = !issue_terminal && job_node_ready_conn(conn, job).await?;
    Ok(job_ready(false, false, issue_terminal, dag_ready))
}

async fn job_issue_terminal_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job: &DbJob,
) -> DbResult<bool> {
    match job.issue_id.as_deref() {
        Some(issue_id) => super::recompute::issue_is_terminal_conn(conn, issue_id).await,
        None => Ok(false),
    }
}

async fn job_node_ready_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job: &DbJob,
) -> DbResult<bool> {
    let Some(node_id) = job.recipe_node_id.as_deref() else {
        return Ok(true);
    };
    let Some(execution_id) = job.execution_id.as_deref() else {
        return Ok(true);
    };

    let snapshot = load_execution_snapshot_conn(conn, execution_id).await?;
    let all_nodes = snapshot_nodes_to_db(&snapshot);
    let all_edges = snapshot_edges_to_db(&snapshot);
    let node_map: HashMap<&str, &DbRecipeNode> = all_nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();

    is_action_node_ready_with_snapshot_conn(conn, execution_id, node_id, &all_edges, &node_map)
        .await
}

pub async fn issue_settled(db: &LocalDb, issue_id: &str) -> Result<bool, String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move { issue_settled_conn(conn, &issue_id).await })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn issue_settled_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM action_runs ar
             JOIN executions e ON e.id = ar.execution_id
             WHERE e.issue_id = ?1 AND ar.status IN ('pending', 'running')
             LIMIT 1",
            (issue_id,),
        )
        .await?;
    if rows.next().await?.is_some() {
        return Ok(false);
    }

    let exec_ids = {
        let mut rows = conn
            .query("SELECT id FROM executions WHERE issue_id = ?1", (issue_id,))
            .await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row.text(0)?);
        }
        ids
    };
    for exec_id in &exec_ids {
        if let Ok(ready) =
            find_ready_nodes_conn(conn, exec_id, &["action", "pr"], "action_runs").await
        {
            if !ready.is_empty() {
                return Ok(false);
            }
        }
    }

    let jobs = super::persistence::load_jobs_for_issue_conn(conn, issue_id).await?;
    for job in &jobs {
        let facts = super::recompute::turn_facts(conn, &job.id).await?;
        if facts.live()
            && !(facts.work_state == Some(crate::models::TurnState::Yielded)
                && cairn_db::artifacts::parked_on_resume_gate_conn(conn, &job.id).await?)
        {
            return Ok(false);
        }
        if job.status == "pending" && is_job_dag_ready_conn(conn, job).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn node_map(nodes: &[DbRecipeNode]) -> HashMap<&str, &DbRecipeNode> {
    nodes.iter().map(|node| (node.id.as_str(), node)).collect()
}

async fn find_ready_nodes_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    node_types: &[&str],
    completed_table: &str,
) -> DbResult<Vec<DbRecipeNode>> {
    let snapshot = load_execution_snapshot_conn(conn, execution_id).await?;
    let all_nodes = snapshot_nodes_to_db(&snapshot);
    let all_edges = snapshot_edges_to_db(&snapshot);
    let node_map = node_map(&all_nodes);

    let completed_sql = match completed_table {
        "action_runs" => "SELECT recipe_node_id FROM action_runs WHERE execution_id = ?1",
        "condition_evaluations" => {
            "SELECT recipe_node_id FROM condition_evaluations WHERE execution_id = ?1"
        }
        other => {
            return Err(db_internal(format!(
                "Unsupported completion table: {other}"
            )));
        }
    };
    let mut completed_rows = conn.query(completed_sql, (execution_id,)).await?;
    let mut dispatched_node_ids = HashSet::new();
    while let Some(row) = completed_rows.next().await? {
        dispatched_node_ids.insert(row.text(0)?);
    }

    let mut ready_nodes = Vec::new();
    for node in all_nodes
        .iter()
        .filter(|node| node_types.contains(&node.node_type.as_str()))
    {
        if dispatched_node_ids.contains(&node.id) {
            continue;
        }
        if is_action_node_ready_with_snapshot_conn(
            conn,
            execution_id,
            &node.id,
            &all_edges,
            &node_map,
        )
        .await?
        {
            ready_nodes.push(node.clone());
        }
    }

    Ok(ready_nodes)
}

pub fn find_ready_action_nodes(
    db: Arc<LocalDb>,
    execution_id: &str,
) -> Result<Vec<DbRecipeNode>, String> {
    let execution_id = execution_id.to_string();
    run_advancement_db(async move {
        db.read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                find_ready_nodes_conn(conn, &execution_id, &["action", "pr"], "action_runs").await
            })
        })
        .await
        .map_err(|e| format!("Failed to find ready action nodes: {e}"))
    })
}

pub fn find_ready_condition_nodes(
    db: Arc<LocalDb>,
    execution_id: &str,
) -> Result<Vec<DbRecipeNode>, String> {
    let execution_id = execution_id.to_string();
    run_advancement_db(async move {
        db.read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                find_ready_nodes_conn(
                    conn,
                    &execution_id,
                    &["condition", "decision"],
                    "condition_evaluations",
                )
                .await
            })
        })
        .await
        .map_err(|e| format!("Failed to find ready condition nodes: {e}"))
    })
}

pub fn is_action_node_ready(
    db: Arc<LocalDb>,
    execution_id: &str,
    node_id: &str,
    _recipe_id: &str,
) -> Result<bool, String> {
    let execution_id = execution_id.to_string();
    let node_id = node_id.to_string();
    run_advancement_db(async move {
        db.read(|conn| {
            let execution_id = execution_id.clone();
            let node_id = node_id.clone();
            Box::pin(async move {
                let snapshot = load_execution_snapshot_conn(conn, &execution_id).await?;
                let all_nodes = snapshot_nodes_to_db(&snapshot);
                let all_edges = snapshot_edges_to_db(&snapshot);
                let node_map = node_map(&all_nodes);
                is_action_node_ready_with_snapshot_conn(
                    conn,
                    &execution_id,
                    &node_id,
                    &all_edges,
                    &node_map,
                )
                .await
            })
        })
        .await
        .map_err(|e| format!("Failed to check action node readiness: {e}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{
        ExecutionSnapshot, NodePosition, RecipeEdge, RecipeEdgeType, RecipeNode, RecipeNodeType,
        RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
    };
    use crate::storage::LocalDb;
    use std::collections::HashMap;
    use tempfile::tempdir;

    async fn test_db() -> LocalDb {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("readiness.db"))
            .await
            .unwrap();
        db
    }

    fn node(id: &str, node_type: RecipeNodeType) -> RecipeNode {
        RecipeNode {
            id: id.to_string(),
            node_type,
            name: id.to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: None,
            action_config: None,
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    fn snapshot(issue_id: &str) -> ExecutionSnapshot {
        ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "recipe-1".to_string(),
                name: "Recipe".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes: vec![
                    node("trigger", RecipeNodeType::Trigger),
                    node("agent", RecipeNodeType::Agent),
                ],
                edges: vec![RecipeEdge {
                    id: "edge-1".to_string(),
                    edge_type: RecipeEdgeType::Control,
                    source_node_id: "trigger".to_string(),
                    source_handle: "continue".to_string(),
                    target_node_id: "agent".to_string(),
                    target_handle: "continue".to_string(),
                }],
            },
            HashMap::new(),
            HashMap::new(),
            TriggerContext {
                issue_id: Some(issue_id.to_string()),
                project_id: "p-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
    }

    fn job(issue_id: Option<&str>) -> DbJob {
        DbJob {
            id: "j-1".to_string(),
            execution_id: Some("e-1".to_string()),
            recipe_node_id: Some("agent".to_string()),
            parent_job_id: None,
            branch: None,
            base_commit: None,
            pack_anchor: None,
            current_session_id: None,
            resume_session_id: None,
            status: "pending".to_string(),
            agent_config_id: None,
            issue_id: issue_id.map(str::to_string),
            thread_id: None,
            project_id: "p-1".to_string(),
            task_description: None,
            created_at: 1,
            updated_at: 1,
            completed_at: None,
            parent_tool_use_id: None,
            task_index: None,
            started_at: None,
            model: None,
            node_name: None,
            base_branch: None,
            current_turn_id: None,
            uri_segment: None,
        }
    }

    async fn seed(conn: &cairn_db::storage::TrackedConnection) {
        conn.execute(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)",
            (),
        )
        .await
        .unwrap();
        conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','cairn','/tmp/p',1,1)", ()).await.unwrap();
        conn.execute("INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES ('child','p-1',2,'Child','active','active','none',1,1)", ()).await.unwrap();
        let snapshot_json = snapshot("child").to_json().unwrap();
        conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, snapshot) VALUES ('e-1','recipe-1','child','p-1','running',1,?1)", params![snapshot_json]).await.unwrap();
    }

    fn required_edge(source: &str, target: &str) -> RecipeEdge {
        RecipeEdge {
            id: format!("{source}-{target}"),
            edge_type: RecipeEdgeType::Control,
            source_node_id: source.into(),
            source_handle: "output".into(),
            target_node_id: target.into(),
            target_handle: "input".into(),
        }
    }

    async fn dependency_job(
        conn: &cairn_db::storage::TrackedConnection,
        id: &str,
        node_id: &str,
        status: &str,
        state: Option<&str>,
        created_at: i64,
    ) {
        conn.execute(
            "INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,status,created_at,updated_at)
             VALUES(?1,'e-1',?2,'child','p-1',?3,?4,?4)",
            params![id, node_id, status, created_at],
        ).await.unwrap();
        if let Some(state) = state {
            conn.execute(
                "INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                 VALUES(?1,?1,?2,1,?3,'initial',?4,?4)",
                params![format!("turn-{id}"), id, state, created_at],
            ).await.unwrap();
        }
    }

    async fn owed(conn: &cairn_db::storage::TrackedConnection) -> Option<OwedWork> {
        owed_work_conn(conn, &["e-1".to_string()])
            .await
            .unwrap()
            .remove("e-1")
    }

    async fn dependency_result(
        conn: &cairn_db::storage::TrackedConnection,
        snapshot: &ExecutionSnapshot,
        claimed: &[&str],
    ) -> HashSet<String> {
        let impossible = dependency_impossible_nodes(
            conn,
            "e-1",
            snapshot,
            &claimed.iter().map(|id| id.to_string()).collect(),
        )
        .await
        .unwrap();
        for id in &impossible {
            assert!(
                any_can_inherit_failure(snapshot, &HashSet::from([id.clone()])),
                "the heal would skip {id}, which the analysis finds impossible"
            );
        }
        impossible
    }

    #[tokio::test]
    async fn dependency_impossibility_crosses_unstarted_pr_action_condition_and_decision() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await;
                let mut s = snapshot("child");
                s.recipe.nodes = vec![
                    node("planner", RecipeNodeType::Agent),
                    node("builder", RecipeNodeType::Agent),
                    node("pr", RecipeNodeType::Pr),
                    node("condition", RecipeNodeType::Condition),
                    node("decision", RecipeNodeType::Decision),
                    node("action", RecipeNodeType::Action),
                    node("review", RecipeNodeType::Agent),
                    node("parallel", RecipeNodeType::Agent),
                ];
                let path = [
                    "planner",
                    "builder",
                    "pr",
                    "condition",
                    "decision",
                    "action",
                    "review",
                ];
                s.recipe.edges = path
                    .windows(2)
                    .map(|pair| required_edge(pair[0], pair[1]))
                    .collect();
                dependency_job(
                    conn,
                    "planner-job",
                    "planner",
                    "complete",
                    Some("complete"),
                    1,
                )
                .await;
                dependency_job(conn, "builder-job", "builder", "failed", Some("failed"), 1).await;
                dependency_job(conn, "review-job", "review", "pending", None, 1).await;
                dependency_job(
                    conn,
                    "parallel-job",
                    "parallel",
                    "running",
                    Some("running"),
                    1,
                )
                .await;
                let expected: HashSet<String> = ["pr", "condition", "decision", "action", "review"]
                    .into_iter()
                    .map(str::to_string)
                    .collect();
                assert_eq!(dependency_result(conn, &s, &[]).await, expected);
                conn.execute("UPDATE jobs SET status='failed' WHERE id='review-job'", ())
                    .await?;
                conn.execute(
                    "UPDATE turns SET state='interrupted' WHERE job_id='builder-job'",
                    (),
                )
                .await?;
                assert!(dependency_result(conn, &s, &[]).await.is_empty());
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn dependency_impossibility_preserves_current_attempts_live_claimed_and_outcomes() {
        let db = test_db().await;
        db.write(|conn| Box::pin(async move {
            seed(conn).await;
            let mut s = snapshot("child");
            s.recipe.nodes = vec![node("root", RecipeNodeType::Agent)];
            s.recipe.edges.clear();
            dependency_job(conn, "root-job", "root", "failed", Some("failed"), 1).await;
            let cases = [
                ("pending", "pending", None, true),
                ("inherited", "failed", None, true),
                ("live", "running", Some("running"), false),
                ("yielded", "running", Some("yielded"), false),
                ("stopped-target", "pending", Some("interrupted"), false),
                ("cancelled-target", "pending", Some("cancelled"), false),
                ("complete", "complete", Some("complete"), false),
                ("output-gate", "blocked", Some("complete"), false),
                ("claimed", "pending", None, false),
                ("starting", "pending", None, false),
                ("retry", "failed", Some("failed"), false),
            ];
            for (id, status, state, _) in cases {
                s.recipe.nodes.push(node(id, RecipeNodeType::Agent));
                s.recipe.nodes.push(node(&format!("{id}-child"), RecipeNodeType::Agent));
                s.recipe.edges.push(required_edge("root", id));
                s.recipe.edges.push(required_edge(id, &format!("{id}-child")));
                dependency_job(conn, id, id, status, state, 1).await;
            }
            dependency_job(conn, "retry-success", "retry", "complete", Some("complete"), 2).await;
            conn.execute("INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('start-run','starting','starting',2,2)", ()).await?;
            dependency_job(conn, "archived-root", "root", "pending", None, 0).await;
            let result = dependency_result(conn, &s, &["claimed", "archived-root"]).await;
            for (id, _, _, impossible) in cases {
                assert_eq!(result.contains(id), impossible, "{id}");
                assert_eq!(result.contains(&format!("{id}-child")), impossible, "{id} child");
            }
            dependency_job(conn, "root-retry", "root", "complete", Some("complete"), 2).await;
            assert!(dependency_result(conn, &s, &[]).await.is_empty());
            Ok(())
        })).await.unwrap();
    }

    #[tokio::test]
    async fn dependency_impossibility_requires_positive_failure_not_stop_or_missing_work() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await;
                Ok(())
            })
        })
        .await
        .unwrap();

        let reads_before = db.read_statement_count();
        db.read(|conn| {
            Box::pin(async move {
                let mut s = snapshot("child");
                s.recipe.nodes = (0..12)
                    .map(|i| node(&format!("unstarted-{i}"), RecipeNodeType::Agent))
                    .collect();
                s.recipe.edges.clear();
                assert!(dependency_result(conn, &s, &[]).await.is_empty());
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(
            db.read_statement_count() - reads_before,
            3,
            "one job read, one action-run read, and one condition read",
        );

        db.write(|conn| Box::pin(async move {
            let mut s = snapshot("child");
            s.recipe.nodes.clear();
            s.recipe.edges.clear();
            let cases = [
                ("failed-turn", "failed", Some("failed"), None, true),
                ("stale-complete", "complete", Some("failed"), None, true),
                ("failed-run", "failed", None, Some("failed"), true),
                ("crashed-run", "failed", None, Some("crashed"), true),
                ("stopped", "failed", Some("interrupted"), Some("crashed"), false),
                ("cancelled-turn", "pending", Some("cancelled"), Some("failed"), false),
                ("cancelled-job", "cancelled", Some("failed"), None, false),
                ("inherited", "failed", None, None, false),
                ("parked", "pending", None, None, false),
                ("blocked", "blocked", Some("complete"), None, false),
                ("ordinary-exit", "pending", None, Some("exited"), false),
            ];
            for (id, status, state, run, _) in cases {
                s.recipe.nodes.push(node(id, RecipeNodeType::Agent));
                let child = format!("{id}-child");
                s.recipe.nodes.push(node(&child, RecipeNodeType::Agent));
                s.recipe.edges.push(required_edge(id, &child));
                dependency_job(conn, id, id, status, state, 1).await;
                if let Some(run) = run {
                    conn.execute("INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES(?1,?2,?3,1,1)",
                        params![format!("run-{id}"), id, run]).await?;
                }
            }
            let result = dependency_result(conn, &s, &[]).await;
            for (id, _, _, _, impossible) in cases {
                assert_eq!(result.contains(&format!("{id}-child")), impossible, "{id}");
            }
            conn.execute("UPDATE runs SET exit_reason='user_stop' WHERE job_id='failed-run'", ()).await?;
            conn.execute("UPDATE turns SET end_reason='user_stop' WHERE job_id='failed-turn'", ()).await?;
            let stopped = dependency_result(conn, &s, &[]).await;
            assert!(!stopped.contains("failed-run-child"));
            assert!(!stopped.contains("failed-turn-child"));
            Ok(())
        })).await.unwrap();
    }

    #[tokio::test]
    async fn dependency_impossibility_respects_readiness_edges_ports_and_action_attempts() {
        let db = test_db().await;
        db.write(|conn| Box::pin(async move {
            seed(conn).await;
            let mut s = snapshot("child");
            s.recipe.nodes = vec![node("root", RecipeNodeType::Agent)];
            s.recipe.edges.clear();
            dependency_job(conn, "root", "root", "failed", Some("failed"), 1).await;
            for (id, kind) in [
                ("pr", RecipeNodeType::Pr), ("action", RecipeNodeType::Action),
                ("condition", RecipeNodeType::Condition), ("decision", RecipeNodeType::Decision),
                ("trigger", RecipeNodeType::Trigger), ("open-pr", RecipeNodeType::Pr),
                ("failed-action", RecipeNodeType::Action),
            ] {
                s.recipe.nodes.push(node(id, kind));
                s.recipe.edges.push(required_edge("root", id));
                let child = format!("{id}-child");
                s.recipe.nodes.push(node(&child, RecipeNodeType::Agent));
                let mut edge = required_edge(id, &child);
                edge.source_handle = "open".into();
                s.recipe.edges.push(edge);
            }
            for id in ["continue", "data"] {
                s.recipe.nodes.push(node(id, RecipeNodeType::Agent));
                let mut edge = required_edge("root", id);
                if id == "continue" { edge.target_handle = "continue".into(); }
                else { edge.edge_type = RecipeEdgeType::Context; }
                s.recipe.edges.push(edge);
            }
            conn.execute("INSERT INTO pr_node_port_fires(id,execution_id,recipe_node_id,port,fired_at) VALUES('fire','e-1','pr','open',1)", ()).await?;
            for (id, status, time) in [("action", "complete", 1), ("open-pr", "blocked", 1), ("failed-action", "running", 1), ("failed-action", "failed", 2)] {
                conn.execute("INSERT INTO action_runs(id,execution_id,recipe_node_id,action_config_id,project_id,status,created_at) VALUES(?1,'e-1',?2,'builtin:pr','p-1',?3,?4)",
                    params![format!("{id}-{time}"), id, status, time]).await?;
            }
            for id in ["condition", "decision"] {
                conn.execute("INSERT INTO condition_evaluations(id,execution_id,recipe_node_id,result_port,outcome,evaluated_at) VALUES(?1,'e-1',?1,'open','routed',1)", params![id]).await?;
                conn.execute("INSERT INTO condition_evaluations(id,execution_id,recipe_node_id,result_port,outcome,evaluated_at) VALUES(?1,'e-1',?2,'other','routed',2)",
                    params![format!("{id}-new"), id]).await?;
                conn.execute("INSERT INTO condition_evaluations(id,execution_id,recipe_node_id,result_port,outcome,evaluated_at) VALUES(?1,'e-1',?2,'','blocked',3)",
                    params![format!("{id}-blocked"), id]).await?;
            }
            let result = dependency_result(conn, &s, &[]).await;
            assert_eq!(result, ["pr", "failed-action-child"].into_iter().map(str::to_string).collect());
            for (id, reachable) in [("pr", true), ("failed-action-child", true), ("trigger-child", false), ("continue", false), ("data", false)] {
                assert_eq!(any_can_inherit_failure(&s, &HashSet::from([id.to_string()])), reachable, "{id}");
            }
            s.recipe.edges.iter_mut().find(|e| e.source_node_id == "pr").unwrap().source_handle = "merge".into();
            assert!(dependency_result(conn, &s, &[]).await.contains("pr-child"));
            Ok(())
        })).await.unwrap();
    }

    #[tokio::test]
    async fn dependency_impossibility_distinguishes_abandoned_output_from_blocked_and_late_output()
    {
        let db = test_db().await;
        db.write(|conn| Box::pin(async move {
            seed(conn).await;
            let mut s = snapshot("child");
            let mut output = node("output", RecipeNodeType::Artifact);
            output.artifact_config = Some(serde_json::from_value(serde_json::json!({
                "name": "result", "schema": {"type": "object"}
            })).unwrap());
            s.recipe.nodes = vec![
                node("builder", RecipeNodeType::Agent),
                node("pr", RecipeNodeType::Pr),
                node("review", RecipeNodeType::Agent),
                output,
            ];
            let mut context = required_edge("builder", "output");
            context.edge_type = RecipeEdgeType::Context;
            context.source_handle = "context-out".into();
            context.target_handle = "context-in".into();
            s.recipe.edges = vec![
                required_edge("builder", "pr"),
                required_edge("pr", "review"),
                context,
            ];
            dependency_job(conn, "builder", "builder", "complete", Some("complete"), 1).await;
            dependency_job(conn, "review", "review", "pending", None, 1).await;
            assert!(dependency_result(conn, &s, &[]).await.is_empty());
            conn.execute("UPDATE jobs SET return_abandoned_at=2 WHERE id='builder'", ()).await?;
            let expected = ["pr", "review"].into_iter().map(str::to_string).collect();
            assert_eq!(dependency_result(conn, &s, &[]).await, expected);
            conn.execute("INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,confirmed,created_at,updated_at)
                VALUES('living','builder','custom','notes','{}',1,3,3)", ()).await?;
            assert!(dependency_result(conn, &s, &[]).await.contains("review"));
            conn.execute("UPDATE jobs SET status='failed' WHERE id='builder'", ()).await?;
            conn.execute("INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,confirmed,created_at,updated_at)
                VALUES('result','builder','custom','result','{}',1,4,4)", ()).await?;
            assert!(dependency_result(conn, &s, &[]).await.is_empty());
            Ok(())
        })).await.unwrap();
    }

    #[tokio::test]
    async fn dependency_impossibility_walks_large_shared_dag_without_depth_limit() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await;
                let mut s = snapshot("child");
                s.recipe.nodes = vec![node("root", RecipeNodeType::Agent)];
                s.recipe.edges.clear();
                dependency_job(conn, "root", "root", "failed", Some("failed"), 1).await;
                for index in 0..512 {
                    let id = format!("node-{index}");
                    s.recipe.nodes.push(node(&id, RecipeNodeType::Action));
                    let previous = if index == 0 {
                        "root".into()
                    } else {
                        format!("node-{}", index - 1)
                    };
                    s.recipe.edges.push(required_edge(&previous, &id));
                    if index > 1 {
                        s.recipe.edges.push(required_edge("node-0", &id));
                    }
                }
                assert_eq!(dependency_result(conn, &s, &[]).await.len(), 512);
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_issue_scoped_job_is_ready_on_dag_grounds_alone() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await;
                assert!(is_job_ready_conn(conn, &job(None)).await.unwrap());
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn queue_readiness_follows_the_builder_and_pr_workflow_edges() {
        let db = test_db().await;
        db.write(|conn| Box::pin(async move {
            seed(conn).await;
            let mut graph = snapshot("child");
            graph.recipe.nodes = vec![
                node("planner", RecipeNodeType::Agent),
                node("builder", RecipeNodeType::Agent),
                node("pr", RecipeNodeType::Pr),
            ];
            graph.recipe.edges = vec![
                required_edge("planner", "builder"),
                required_edge("builder", "pr"),
            ];
            conn.execute(
                "UPDATE executions SET snapshot=?1 WHERE id='e-1'",
                params![graph.to_json().unwrap()],
            ).await?;
            dependency_job(conn, "p-job", "planner", "running", Some("running"), 1).await;
            dependency_job(conn, "b-job", "builder", "pending", None, 2).await;
            assert_eq!(owed(conn).await, None);

            conn.execute("UPDATE jobs SET status='complete' WHERE id='p-job'", ()).await?;
            conn.execute("UPDATE turns SET state='complete' WHERE job_id='p-job'", ()).await?;
            assert_eq!(owed(conn).await, Some(OwedWork::Job));

            conn.execute("UPDATE jobs SET status='complete' WHERE id='b-job'", ()).await?;
            assert_eq!(owed(conn).await, Some(OwedWork::Action));
            conn.execute(
                "INSERT INTO action_runs(id,execution_id,recipe_node_id,action_config_id,issue_id,project_id,status,created_at)
                   VALUES('pr-action','e-1','pr','builtin:pr','child','p-1','running',3)",
                (),
            ).await?;
            assert_eq!(owed(conn).await, Some(OwedWork::Action));
            conn.execute("UPDATE action_runs SET status='blocked' WHERE id='pr-action'", ()).await?;
            assert_eq!(owed(conn).await, None);
            Ok(())
        })).await.unwrap();
    }

    #[tokio::test]
    async fn issue_settled_reflects_job_and_action_states() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await;
                conn.execute(
                    "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, status, created_at, updated_at)
                     VALUES('j-1','e-1','agent','child','p-1','pending',1,1)",
                    (),
                )
                .await
                .unwrap();
                assert!(
                    !issue_settled_conn(conn, "child").await.unwrap(),
                    "a pending DAG-ready job is imminent work"
                );

                conn.execute("UPDATE jobs SET status='complete' WHERE id='j-1'", ())
                    .await
                    .unwrap();
                assert!(issue_settled_conn(conn, "child").await.unwrap());

                conn.execute(
                    "INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at)
                     VALUES('ar','e-1','pr','builtin:pr','child','p-1','running',1)",
                    (),
                )
                .await
                .unwrap();
                assert!(
                    !issue_settled_conn(conn, "child").await.unwrap(),
                    "a transient action_run is imminent work"
                );

                conn.execute("UPDATE action_runs SET status='blocked' WHERE id='ar'", ())
                    .await
                    .unwrap();
                assert!(issue_settled_conn(conn, "child").await.unwrap());
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_idle_delivery_builder_is_settled_and_owes_its_pr_only_once_confirmed() {
        let db = test_db().await;
        db.write(|conn| Box::pin(async move {
            seed(conn).await;
            let pr: RecipeNode = serde_json::from_value(serde_json::json!({
                "id": "pr", "nodeType": "pr", "name": "pr",
                "position": {"x": 0.0, "y": 0.0},
                "actionConfig": {"inputSchema": {"name": "create-pr"}}
            }))
            .unwrap();
            let mut graph = snapshot("child");
            graph.recipe.nodes = vec![
                node("trigger", RecipeNodeType::Trigger),
                node("builder", RecipeNodeType::Agent),
                pr,
            ];
            graph.recipe.edges = vec![
                required_edge("trigger", "builder"),
                RecipeEdge {
                    id: "builder-publish".into(),
                    edge_type: RecipeEdgeType::Control,
                    source_node_id: "builder".into(),
                    source_handle: crate::models::PUBLISH_HANDLE.into(),
                    target_node_id: "pr".into(),
                    target_handle: "input".into(),
                },
            ];
            assert!(crate::inputs::is_delivery_node(&graph, "builder"));
            conn.execute(
                "UPDATE executions SET snapshot=?1 WHERE id='e-1'",
                params![graph.to_json().unwrap()],
            ).await?;
            dependency_job(conn, "b-job", "builder", "idle", Some("complete"), 1).await;
            assert!(issue_settled_conn(conn, "child").await?, "an Idle delivery builder is a rest state");
            assert_eq!(owed(conn).await, None, "nothing is published yet");

            conn.execute(
                "INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,confirmed,created_at,updated_at)
                 VALUES('pr-artifact','b-job','create-pr','{}',1,'create-pr',0,2,2)",
                (),
            ).await?;
            assert!(issue_settled_conn(conn, "child").await?);
            assert_eq!(owed(conn).await, None, "an unconfirmed create-pr publishes nothing");

            conn.execute("UPDATE artifacts SET confirmed=1 WHERE id='pr-artifact'", ()).await?;
            assert_eq!(owed(conn).await, Some(OwedWork::Action), "the confirmed create-pr owes the PR");
            assert!(
                !issue_settled_conn(conn, "child").await?,
                "an owed PR is imminent work while the builder rests Idle"
            );

            conn.execute(
                "INSERT INTO action_runs(id,execution_id,recipe_node_id,action_config_id,issue_id,project_id,status,created_at)
                   VALUES('pr-action','e-1','pr','builtin:pr','child','p-1','running',3)",
                (),
            ).await?;
            assert!(!issue_settled_conn(conn, "child").await?, "the PR opening is imminent work");
            conn.execute("UPDATE action_runs SET status='blocked' WHERE id='pr-action'", ()).await?;
            assert!(issue_settled_conn(conn, "child").await?, "the open PR and the Idle builder are at rest");
            assert_eq!(owed(conn).await, None);
            Ok(())
        })).await.unwrap();
    }

    #[tokio::test]
    async fn a_resume_gate_park_rests_the_issue_and_other_waits_do_not() {
        let db = test_db().await;
        db.write(|conn| Box::pin(async move {
            seed(conn).await;
            for sql in [
                "INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,status,created_at,updated_at)
                   VALUES('j-1','e-1','agent','child','p-1','running',1,1)",
                "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                   VALUES('s-1','j-1','claude','open',1,1,1)",
                "INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
                   VALUES('r-1','p-1','j-1','s-1','live',1,1)",
                "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at)
                   VALUES('t-1','s-1','r-1','j-1',1,'yielded','wait','initial',1,1)",
                "UPDATE jobs SET current_session_id='s-1', current_turn_id='t-1' WHERE id='j-1'",
                "INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,confirmed,resumes_producer,created_at,updated_at)
                   VALUES('plan-1','j-1','plan','{}',1,'plan',0,1,1,1)",
            ] {
                conn.execute(sql, ()).await?;
            }
            let wait = |id: &'static str, kind: &'static str, condition: &'static str| {
                format!(
                    "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
                     VALUES('{id}','j-1','r-1','s-1','t-1','call-{id}','{condition}','pending',1,'{kind}')"
                )
            };
            assert!(
                !issue_settled_conn(conn, "child").await?,
                "a yielded wait with no parked gate is work in flight"
            );
            conn.execute(
                &wait("gate", "artifact_gate", r#"{"kind":"artifact_gate","artifact_job_id":"j-1","output_name":"plan","version":1,"artifact_uri":"cairn://p/cairn/2/1/agent/plan"}"#),
                (),
            ).await?;
            assert!(issue_settled_conn(conn, "child").await?, "parked on its gate: at rest");

            conn.execute(
                &wait("batch", "run_batch", r#"{"kind":"run_batch","request_id":"req"}"#),
                (),
            ).await?;
            assert!(
                !issue_settled_conn(conn, "child").await?,
                "a batch parked beside the gate is work in flight"
            );
            conn.execute("UPDATE agent_waits SET state='resolving' WHERE id='batch'", ()).await?;
            assert!(!issue_settled_conn(conn, "child").await?, "and so is one resolving");
            conn.execute("DELETE FROM agent_waits WHERE id='batch'", ()).await?;
            assert!(issue_settled_conn(conn, "child").await?);

            conn.execute("UPDATE turns SET yield_reason='provider_limit' WHERE id='t-1'", ()).await?;
            assert!(
                !issue_settled_conn(conn, "child").await?,
                "a provider-limit hold is not a gate park"
            );
            conn.execute("UPDATE turns SET yield_reason='wait' WHERE id='t-1'", ()).await?;

            conn.execute("DELETE FROM artifacts WHERE id='plan-1'", ()).await?;
            assert!(
                !issue_settled_conn(conn, "child").await?,
                "a gate whose version was never stored waits on nothing reviewable"
            );
            Ok(())
        })).await.unwrap();
    }

    #[tokio::test]
    async fn jobs_on_a_resolved_issue_are_never_ready() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                seed(conn).await;
                assert!(is_job_ready_conn(conn, &job(Some("child"))).await.unwrap());
                for status in ["merged", "closed"] {
                    conn.execute(
                        "UPDATE issues SET status = ?1 WHERE id = 'child'",
                        params![status],
                    )
                    .await
                    .unwrap();
                    assert!(
                        !is_job_ready_conn(conn, &job(Some("child"))).await.unwrap(),
                        "a pending job on a {status} issue must never be claimed"
                    );
                }
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}
