use super::*;
use crate::models::{RecipeNode, RecipeNodeType, TurnState};
use crate::transitions::outcome::{recompute_execution_status_conn, recompute_issue_status_conn};
use crate::transitions::projection::{
    blocked_on_missing_output, derive_job_status, settle_for_terminal_issue, CheckpointGate,
    JobFacts, Resolution,
};
use cairn_db::storage::StatementCache;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::LazyLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeCause {
    Derived,
    InheritedFailure,
    IssueResolved,
    Repaired,
}

#[derive(Debug, Clone)]
pub struct JobStatusChange {
    pub job_id: String,
    pub from: JobStatus,
    pub to: JobStatus,
    pub issue_id: Option<String>,
    pub project_id: String,
    pub parent_job_id: Option<String>,
    pub parent_tool_use_id: Option<String>,
    pub blocked_reason: Option<String>,
    pub cause: ChangeCause,
}

async fn has_active_run(cache: &StatementCache<'_>, job_id: &str) -> DbResult<bool> {
    static SQL: LazyLock<String> = LazyLock::new(|| {
        format!(
            "SELECT 1 FROM runs r
             WHERE r.job_id = ?1 AND r.status IN ('starting', 'live')
               AND NOT (
                 r.status = 'live' AND EXISTS (
                   SELECT 1 FROM turns t
                   WHERE t.id = (
                     SELECT latest.id FROM turns latest
                     WHERE latest.job_id = ?1
                       AND NOT {UNSERVED_LAUNCH}
                     ORDER BY latest.created_at DESC, latest.sequence DESC LIMIT 1
                   )
                     AND t.run_id = r.id
                     AND t.state IN ('interrupted', 'cancelled')
                     AND t.end_reason = 'user_stop'
                 )
               )
             LIMIT 1"
        )
    });
    Ok(cache.first(&SQL, (job_id,)).await?.is_some())
}

pub const INLINE_CAPTURE: &str = "its committing call is still waiting inline";

async fn has_live_detached_batch(cache: &StatementCache<'_>, job_id: &str) -> DbResult<bool> {
    Ok(cache
        .first(
            "SELECT 1 FROM run_batch_detached
             WHERE job_id = ?1 AND state IN ('parked', 'running') AND reason <> ?2
             LIMIT 1",
            (job_id, INLINE_CAPTURE),
        )
        .await?
        .is_some())
}

async fn job_work_live(
    cache: &StatementCache<'_>,
    job_id: &str,
    turn: &TurnFacts,
) -> DbResult<bool> {
    Ok(turn.work_live(has_active_run(cache, job_id).await?)
        || has_live_detached_batch(cache, job_id).await?)
}

impl JobStatusChange {
    fn for_sweep_job(
        job: &SweepJob,
        from: JobStatus,
        to: JobStatus,
        cause: ChangeCause,
        blocked_reason: Option<String>,
    ) -> Self {
        JobStatusChange {
            job_id: job.id.clone(),
            from,
            to,
            issue_id: job.issue_id.clone(),
            project_id: job.project_id.clone(),
            parent_job_id: job.parent_job_id.clone(),
            parent_tool_use_id: job.parent_tool_use_id.clone(),
            blocked_reason,
            cause,
        }
    }

    pub fn is_announced(&self) -> bool {
        self.cause == ChangeCause::Derived
    }

    pub fn parent_resume(&self) -> Option<crate::runtime::ParentResume> {
        self.parent_job_id.as_ref()?;
        if !self.to.is_terminal() {
            return None;
        }
        match self.cause {
            ChangeCause::Derived | ChangeCause::InheritedFailure => {
                Some(crate::runtime::ParentResume::Live)
            }
            ChangeCause::Repaired => Some(crate::runtime::ParentResume::Repair),
            ChangeCause::IssueResolved => None,
        }
    }

    pub fn fires_job_ended(&self) -> bool {
        matches!(self.to, JobStatus::Complete | JobStatus::Failed) && self.parent_job_id.is_none()
    }

    pub fn emits_blocked_lifecycle_message(&self) -> bool {
        self.to == JobStatus::Blocked && self.blocked_reason.is_none()
    }

    pub fn settles_for_review(&self) -> bool {
        matches!(
            self.to,
            JobStatus::Complete | JobStatus::Failed | JobStatus::Idle | JobStatus::Blocked
        )
    }
}

struct SweepJob {
    id: String,
    recipe_node_id: Option<String>,
    parent_job_id: Option<String>,
    status: JobStatus,
    issue_id: Option<String>,
    project_id: String,
    parent_tool_use_id: Option<String>,
    thread_session: bool,
}

fn thread_session_sql() -> String {
    format!(
        "CASE WHEN j.thread_id IS NOT NULL AND {} THEN 1 ELSE 0 END",
        cairn_db::lineage::SESSION_JOB_SHAPE
    )
}

fn gate_for(
    node: Option<&RecipeNode>,
    confirm_policy: Option<crate::models::ConfirmPolicy>,
) -> CheckpointGate {
    match node {
        Some(n) if n.node_type == RecipeNodeType::Checkpoint => CheckpointGate::Command,
        _ => match confirm_policy {
            Some(crate::models::ConfirmPolicy::User) => CheckpointGate::ConfirmGate,
            _ => CheckpointGate::None,
        },
    }
}

#[derive(Debug, Clone, Default)]
pub struct TurnFacts {
    pub work_state: Option<TurnState>,
    pub outcome_state: Option<TurnState>,
    pub work_end_reason: Option<crate::models::TurnEndReason>,
    pub work_ended_at: Option<i64>,
    pub awaiting_watchdog_recovery: bool,
    pub restart_resume_owed: bool,
}

impl TurnFacts {
    pub fn work_truncated(&self) -> bool {
        !self.restart_resume_owed
            && self.work_state == Some(TurnState::Interrupted)
            && self
                .work_end_reason
                .as_ref()
                .is_some_and(crate::models::TurnEndReason::truncates_work)
    }

    pub fn live(&self) -> bool {
        matches!(
            self.work_state,
            Some(TurnState::Running | TurnState::Pending | TurnState::Yielded)
        ) || self.awaiting_watchdog_recovery
    }

    fn latest_turn_settled(&self) -> bool {
        if self.restart_resume_owed {
            return false;
        }
        matches!(
            self.work_state,
            Some(TurnState::Complete | TurnState::Failed)
        ) || (self.work_state == Some(TurnState::Interrupted)
            && self
                .work_end_reason
                .as_ref()
                .is_some_and(crate::models::TurnEndReason::truncates_work))
    }

    pub fn work_live(&self, active_run: bool) -> bool {
        self.live() || (active_run && !self.latest_turn_settled())
    }
}

const UNSERVED_LAUNCH: &str =
    "(state = 'cancelled' AND COALESCE(end_reason, '') = 'launch_refused')";

const TURN_FACTS_SQL: &str = "SELECT o.state,
           EXISTS (
             SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id AND t.job_id=j.id
             WHERE j.id=?1 AND t.state='yielded' AND t.yield_reason='provider_limit'
           )
         FROM (SELECT 1) AS anchor
         LEFT JOIN (
           SELECT state FROM turns
           WHERE job_id = ?1 AND state IN ('complete', 'failed')
           ORDER BY created_at DESC, sequence DESC LIMIT 1
         ) AS o ON 1 = 1";

pub async fn turn_facts(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<TurnFacts> {
    turn_facts_with(&StatementCache::new(conn), job_id).await
}

pub(super) async fn turn_facts_with(
    cache: &StatementCache<'_>,
    job_id: &str,
) -> DbResult<TurnFacts> {
    let Some(row) = cache.first(TURN_FACTS_SQL, (job_id,)).await? else {
        return Ok(TurnFacts::default());
    };
    let outcome = row.opt_text(0)?;
    let provider_held = row.i64(1)? != 0;
    let work = cairn_db::job_head::work_head_turn(cache, job_id).await?;
    let watchdog_cut = work.as_ref().is_some_and(|head| {
        head.state.parse::<TurnState>().ok() == Some(TurnState::Interrupted)
            && head
                .end_reason
                .as_deref()
                .and_then(|reason| reason.parse().ok())
                == Some(crate::models::TurnEndReason::WatchdogRecovery)
    });
    let cut = match work.as_ref() {
        Some(head) if watchdog_cut && !provider_held => watchdog_cut_of(cache, &head.id).await?,
        _ => WatchdogCut::Released,
    };
    Ok(turn_facts_from(work, outcome, provider_held, cut))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchdogCut {
    Held,
    HandedToRestartResume,
    Released,
}

async fn watchdog_cut_of(cache: &StatementCache<'_>, turn_id: &str) -> DbResult<WatchdogCut> {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT EXISTS (SELECT 1 FROM codex_watchdog_leases w
                             WHERE w.run_id = t.run_id AND w.session_id = t.session_id
                               AND w.state = 'recovery_claimed'),
                    {}
               FROM turns t WHERE t.id = ?1",
            cairn_db::watchdog_handover::handed_over_cut_sql("t")
        )
    });
    let Some(row) = cache.first(&SQL, (turn_id,)).await? else {
        return Ok(WatchdogCut::Released);
    };
    Ok(if row.i64(0)? != 0 {
        WatchdogCut::Held
    } else if row.i64(1)? != 0 {
        WatchdogCut::HandedToRestartResume
    } else {
        WatchdogCut::Released
    })
}

fn turn_facts_from(
    work: Option<cairn_db::job_head::WorkHead>,
    outcome: Option<String>,
    provider_held: bool,
    cut: WatchdogCut,
) -> TurnFacts {
    let state = |raw: Option<String>| raw.and_then(|s| s.parse::<TurnState>().ok());
    let work_state = if provider_held {
        Some(TurnState::Yielded)
    } else {
        state(work.as_ref().map(|head| head.state.clone()))
    };
    let work_end_reason = if provider_held {
        None
    } else {
        work.as_ref()
            .and_then(|head| head.end_reason.as_deref())
            .and_then(|reason| reason.parse().ok())
    };
    TurnFacts {
        work_state,
        outcome_state: state(outcome),
        work_end_reason,
        work_ended_at: work.and_then(|head| head.ended),
        awaiting_watchdog_recovery: cut == WatchdogCut::Held,
        restart_resume_owed: cut == WatchdogCut::HandedToRestartResume,
    }
}

async fn latest_run_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT status FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (job_id,),
        )
        .await?;
    rows.next().await?.map(|r| r.text(0)).transpose()
}

fn is_terminal_run_status_str(status: &str) -> bool {
    matches!(
        status,
        "exited" | "crashed" | "complete" | "completed" | "failed"
    )
}

async fn artifact_fact(
    cache: &StatementCache<'_>,
    job_id: &str,
    required_name: Option<&str>,
) -> DbResult<Option<bool>> {
    let row = match required_name {
        Some(name) => {
            cache
                .first(
                    "SELECT confirmed FROM artifacts WHERE job_id = ?1 AND output_name = ?2 ORDER BY version DESC LIMIT 1",
                    params![job_id, name],
                )
                .await?
        }
        None => {
            cache
                .first(
                    "SELECT confirmed FROM artifacts WHERE job_id = ?1 ORDER BY version DESC LIMIT 1",
                    (job_id,),
                )
                .await?
        }
    };
    Ok(row.map(|r| r.i64(0)).transpose()?.map(|v| v != 0))
}

async fn output_abandoned_fact(cache: &StatementCache<'_>, job_id: &str) -> DbResult<bool> {
    Ok(
        match cache
            .first(
                "SELECT return_abandoned_at IS NOT NULL FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?
        {
            Some(row) => row.i64(0)? != 0,
            None => false,
        },
    )
}

pub async fn force_fail_job_turn_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    let latest = {
        let mut rows = conn
            .query(
                "SELECT id, state, session_id, sequence
                 FROM turns WHERE job_id = ?1 ORDER BY created_at DESC, sequence DESC LIMIT 1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?)))
            .transpose()?
    };

    match latest {
        Some((turn_id, state, _session, _seq))
            if !state
                .parse::<TurnState>()
                .map(|s| s.is_terminal())
                .unwrap_or(false) =>
        {
            conn.execute(
                "UPDATE turns SET state = 'failed', ended_at = ?1, updated_at = ?2 WHERE id = ?3",
                params![now, now, turn_id.as_str()],
            )
            .await?;
            {
                use cairn_db::stored_status::notifications as stored;
                let _ = stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator)
                    .await?;
            }
            let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                conn,
                &turn_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
        }
        other => {
            let (session_id, predecessor_id, sequence) = match other {
                Some((turn_id, _state, session, seq)) => (session, Some(turn_id), seq + 1),
                None => {
                    let session = {
                        let mut rows = conn
                            .query(
                                "SELECT current_session_id FROM jobs WHERE id = ?1",
                                (job_id,),
                            )
                            .await?;
                        rows.next()
                            .await?
                            .and_then(|row| row.opt_text(0).ok().flatten())
                            .unwrap_or_else(|| format!("rejected-{job_id}"))
                    };
                    (session, None, 1)
                }
            };
            let turn_id = ids::mint_child(job_id);
            conn.execute(
                "INSERT INTO turns (id, session_id, job_id, sequence, predecessor_id, state,
                                    start_reason, created_at, ended_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'failed', 'retry', ?6, ?6, ?6)",
                params![
                    turn_id.as_str(),
                    session_id.as_str(),
                    job_id,
                    sequence,
                    predecessor_id.as_deref(),
                    now
                ],
            )
            .await?;
            let _ = cairn_db::stored_status::notifications::turn_created(conn, job_id, now).await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
        }
    }
    Ok(())
}

pub async fn issue_is_terminal_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT 1 FROM issues WHERE id = ?1 AND status IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ") LIMIT 1"
            ),
            (issue_id,),
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

struct NodeJobFacts {
    facts: JobFacts,
    turn: TurnFacts,
    required_artifact_name: Option<String>,
}

impl NodeJobFacts {
    fn at_terminal_issue(&self) -> JobFacts {
        let mut facts = self.facts.clone();
        facts.live_turn = false;
        facts.turn_complete = matches!(self.turn.outcome_state, Some(TurnState::Complete));
        facts.turn_failed = matches!(self.turn.outcome_state, Some(TurnState::Failed));
        facts.long_running = false;
        facts.delivery = false;
        facts
    }
}

#[allow(clippy::too_many_arguments)]
async fn node_job_facts(
    cache: &StatementCache<'_>,
    job_id: &str,
    execution_id: &str,
    snapshot: &crate::models::ExecutionSnapshot,
    node_id: &str,
    all_edges_db: &[DbRecipeEdge],
    node_map_db: &HashMap<&str, &DbRecipeNode>,
    upstream_failed: bool,
) -> DbResult<NodeJobFacts> {
    let conn = cache.connection();
    let turn = turn_facts_with(cache, job_id).await?;
    let node = snapshot.recipe.nodes.iter().find(|node| node.id == node_id);
    let dag_ready =
        is_action_node_ready_with(cache, execution_id, node_id, all_edges_db, node_map_db).await?;
    let downstream_schema =
        crate::inputs::find_downstream_artifact_schema_with_snapshot_conn(conn, snapshot, node_id)
            .await?;
    let requires_output = downstream_schema.is_some();
    let confirm_policy = downstream_schema
        .as_ref()
        .map(|schema| schema.confirm_policy);
    let required_artifact_name = downstream_schema
        .as_ref()
        .and_then(|schema| schema.artifact_name.clone());
    let artifact = artifact_fact(cache, job_id, required_artifact_name.as_deref()).await?;
    let output_abandoned = output_abandoned_fact(cache, job_id).await?;
    let run_failed_without_turn = if turn.work_state.is_none() {
        cache
            .first(
                "SELECT status IN ('failed', 'crashed')
                    AND COALESCE(exit_reason, '') NOT IN ('user_stop', 'supply_held', 'reservation_held')
                    AND NOT EXISTS (SELECT 1 FROM turns WHERE job_id = ?1)
             FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (job_id,),
            )
            .await?
            .map(|row| row.i64(0))
            .transpose()?
            .unwrap_or(0)
            != 0
    } else {
        false
    };
    let long_running = crate::inputs::is_long_running_node(snapshot, node_id, requires_output);
    let terminal_retry_without_output = !long_running
        && artifact.is_none()
        && turn.work_end_reason == Some(crate::models::TurnEndReason::ProviderRetryTerminal);
    let facts = JobFacts {
        dag_ready,
        upstream_failed,
        live_turn: job_work_live(cache, job_id, &turn).await?,
        turn_failed: matches!(turn.work_state, Some(TurnState::Failed))
            || run_failed_without_turn
            || terminal_retry_without_output,
        turn_complete: matches!(turn.work_state, Some(TurnState::Complete)),
        turn_truncated: turn.work_truncated(),
        checkpoint: gate_for(node, confirm_policy),
        resolution: if artifact.unwrap_or(false) {
            Resolution::Confirmed
        } else {
            Resolution::Pending
        },
        requires_output,
        artifact_present: artifact.is_some(),
        output_abandoned,
        long_running,
        delivery: crate::inputs::is_delivery_node(snapshot, node_id),
    };
    Ok(NodeJobFacts {
        facts,
        turn,
        required_artifact_name,
    })
}

pub(super) async fn node_failed_on_own_facts(
    cache: &StatementCache<'_>,
    job_id: &str,
    execution_id: &str,
    snapshot: &crate::models::ExecutionSnapshot,
    node_id: &str,
    all_edges_db: &[DbRecipeEdge],
    node_map_db: &HashMap<&str, &DbRecipeNode>,
) -> DbResult<bool> {
    let gathered = node_job_facts(
        cache,
        job_id,
        execution_id,
        snapshot,
        node_id,
        all_edges_db,
        node_map_db,
        false,
    )
    .await?;
    Ok(derive_job_status(&gathered.facts) == JobStatus::Failed)
}

async fn node_less_required_artifact_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let row = {
        let mut rows = conn
            .query(
                "SELECT parent_job_id, agent_config_id, output_contract, execution_id
                 FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|r| {
                Ok::<_, DbError>((
                    r.opt_text(0)?,
                    r.opt_text(1)?,
                    r.opt_text(2)?,
                    r.opt_text(3)?,
                ))
            })
            .transpose()?
    };
    let Some((parent_job_id, agent_config_id, output_contract, execution_id)) = row else {
        return Ok(None);
    };
    if parent_job_id.is_none() {
        if agent_config_id.as_deref() != Some("workflow") {
            return Ok(None);
        }
        let Some(json) = output_contract else {
            return Ok(None);
        };
        let contract: crate::models::DelegatedOutputContract =
            serde_json::from_str(&json).map_err(|e| DbError::internal(e.to_string()))?;
        return Ok(Some(contract.artifact_name()));
    }
    let packet_artifact = match execution_id {
        Some(execution_id) => {
            crate::delegated_packets::find_by_result_job(conn, &execution_id, job_id)
                .await?
                .map(|packet| packet.output_contract.artifact_name())
        }
        None => None,
    };
    Ok(Some(
        packet_artifact.unwrap_or_else(|| "result".to_string()),
    ))
}

async fn node_less_terminal_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    current: &JobStatus,
) -> DbResult<JobStatus> {
    let turn = turn_facts(conn, job_id).await?;
    let Some(required_name) = node_less_required_artifact_conn(conn, job_id).await? else {
        return Ok(match turn.outcome_state {
            Some(TurnState::Complete) => JobStatus::Complete,
            Some(TurnState::Failed) => JobStatus::Failed,
            _ if matches!(current, JobStatus::Complete | JobStatus::Failed) => current.clone(),
            _ => JobStatus::Cancelled,
        });
    };
    let cache = StatementCache::new(conn);
    let artifact_present = artifact_fact(&cache, job_id, Some(&required_name))
        .await?
        .is_some();
    let (turn_complete, turn_failed) = if turn.work_state.is_none() {
        let run_terminal = latest_run_status_conn(conn, job_id)
            .await?
            .map(|s| is_terminal_run_status_str(&s))
            .unwrap_or(false);
        (artifact_present, !artifact_present && run_terminal)
    } else {
        (
            matches!(turn.outcome_state, Some(TurnState::Complete)),
            matches!(turn.outcome_state, Some(TurnState::Failed)),
        )
    };
    let facts = JobFacts {
        dag_ready: true,
        upstream_failed: false,
        live_turn: false,
        turn_failed,
        turn_complete,
        turn_truncated: false,
        checkpoint: CheckpointGate::None,
        resolution: Resolution::Pending,
        requires_output: true,
        artifact_present,
        output_abandoned: output_abandoned_fact(&cache, job_id).await?,
        long_running: false,
        delivery: false,
    };
    Ok(settle_for_terminal_issue(derive_job_status(&facts)))
}

pub async fn is_resolution_cancel_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    let row = {
        let mut rows = conn
            .query(
                "SELECT execution_id, recipe_node_id, thread_id FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|r| Ok::<_, DbError>((r.opt_text(0)?, r.opt_text(1)?, r.opt_text(2)?)))
            .transpose()?
    };
    let Some((execution_id, recipe_node_id, thread_id)) = row else {
        return Ok(false);
    };
    if thread_id.is_some() {
        return Ok(false);
    }
    let Some(execution_id) = execution_id else {
        return Ok(true);
    };
    if crate::canonical::fence_for_job_conn(conn, job_id)
        .await?
        .is_superseded()
    {
        return Ok(false);
    }
    let Some(node_id) = recipe_node_id else {
        return Ok(true);
    };
    let Ok(snapshot) = load_execution_snapshot_conn(conn, &execution_id).await else {
        return Ok(false);
    };
    if !snapshot.recipe.nodes.iter().any(|node| node.id == node_id) {
        return Ok(false);
    }
    let mut rows = conn
        .query(
            "SELECT id FROM jobs WHERE execution_id = ?1 AND recipe_node_id = ?2
             ORDER BY created_at DESC, rowid DESC LIMIT 1",
            params![execution_id.as_str(), node_id.as_str()],
        )
        .await?;
    let newest = crate::storage::next_opt_text(&mut rows, 0).await?;
    Ok(newest.as_deref() == Some(job_id))
}

pub async fn derive_terminal_issue_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    execution_id: Option<&str>,
    recipe_node_id: Option<&str>,
    current: &JobStatus,
) -> DbResult<JobStatus> {
    if let (Some(execution_id), Some(node_id)) = (execution_id, recipe_node_id) {
        let graph = SnapshotGraph::load(conn, execution_id).await?;
        if graph
            .snapshot
            .recipe
            .nodes
            .iter()
            .any(|node| node.id == node_id)
        {
            let cache = StatementCache::new(conn);
            let upstream_failed =
                dependency_impossible_nodes(&cache, execution_id, &graph.snapshot, &HashSet::new())
                    .await?
                    .contains(node_id);
            let gathered = graph
                .node_job_facts(&cache, job_id, execution_id, node_id, upstream_failed)
                .await?;
            return Ok(settle_for_terminal_issue(derive_job_status(
                &gathered.at_terminal_issue(),
            )));
        }
    }
    node_less_terminal_status_conn(conn, job_id, current).await
}

struct SnapshotGraph {
    snapshot: crate::models::ExecutionSnapshot,
    nodes: Vec<DbRecipeNode>,
    edges: Vec<DbRecipeEdge>,
}

impl SnapshotGraph {
    async fn load(
        conn: &cairn_db::storage::TrackedConnection,
        execution_id: &str,
    ) -> DbResult<Self> {
        let snapshot = load_execution_snapshot_conn(conn, execution_id).await?;
        Ok(SnapshotGraph {
            nodes: snapshot_nodes_to_db(&snapshot),
            edges: snapshot_edges_to_db(&snapshot),
            snapshot,
        })
    }

    async fn node_job_facts(
        &self,
        cache: &StatementCache<'_>,
        job_id: &str,
        execution_id: &str,
        node_id: &str,
        upstream_failed: bool,
    ) -> DbResult<NodeJobFacts> {
        let node_map: HashMap<&str, &DbRecipeNode> =
            self.nodes.iter().map(|n| (n.id.as_str(), n)).collect();
        node_job_facts(
            cache,
            job_id,
            execution_id,
            &self.snapshot,
            node_id,
            &self.edges,
            &node_map,
            upstream_failed,
        )
        .await
    }
}

pub async fn derive_node_job_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    execution_id: &str,
    node_id: &str,
) -> DbResult<JobStatus> {
    let graph = SnapshotGraph::load(conn, execution_id).await?;
    let cache = StatementCache::new(conn);
    let upstream_failed =
        dependency_impossible_nodes(&cache, execution_id, &graph.snapshot, &HashSet::new())
            .await?
            .contains(node_id);
    let gathered = graph
        .node_job_facts(&cache, job_id, execution_id, node_id, upstream_failed)
        .await?;
    Ok(derive_job_status(&gathered.facts))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingOutput {
    pub output_name: Option<String>,
    pub since: Option<i64>,
}

pub async fn missing_output_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    execution_id: &str,
    node_id: &str,
) -> DbResult<Option<MissingOutput>> {
    let graph = SnapshotGraph::load(conn, execution_id).await?;
    let gathered = graph
        .node_job_facts(
            &StatementCache::new(conn),
            job_id,
            execution_id,
            node_id,
            false,
        )
        .await?;
    Ok(
        blocked_on_missing_output(&gathered.facts).then_some(MissingOutput {
            output_name: gathered.required_artifact_name,
            since: gathered.turn.work_ended_at,
        }),
    )
}

fn missing_output_reason(
    derived: &JobStatus,
    facts: &JobFacts,
    required_artifact_name: Option<&str>,
) -> Option<String> {
    (*derived == JobStatus::Blocked && blocked_on_missing_output(facts)).then(|| {
        format!(
            "agent ended its turn without producing required output{}",
            required_artifact_name
                .map(|name| format!(": `{name}`"))
                .unwrap_or_default()
        )
    })
}

pub async fn rederive_after_reopen_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Vec<String>> {
    let candidates = {
        let mut rows = conn
            .query(
                "SELECT id, execution_id, recipe_node_id FROM jobs
                 WHERE issue_id = ?1 AND status = 'cancelled' AND thread_id IS NULL
                   AND execution_id IS NOT NULL AND recipe_node_id IS NOT NULL",
                (issue_id,),
            )
            .await?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await? {
            candidates.push((row.text(0)?, row.text(1)?, row.text(2)?));
        }
        candidates
    };

    let mut lifted = Vec::new();
    let mut executions: Vec<String> = Vec::new();
    for (job_id, execution_id, node_id) in candidates {
        if !is_resolution_cancel_conn(conn, &job_id).await? {
            continue;
        }
        let derived = derive_node_job_status_conn(conn, &job_id, &execution_id, &node_id).await?;
        check_reachable(&JobStatus::Cancelled, &derived, &job_id);
        write_job_status(conn, &job_id, &JobStatus::Cancelled, &derived).await?;
        if !derived.is_terminal() {
            conn.execute(
                "UPDATE jobs SET completed_at = NULL WHERE id = ?1",
                (job_id.as_str(),),
            )
            .await?;
        }
        lifted.push(job_id);
        if !executions.contains(&execution_id) {
            executions.push(execution_id);
        }
    }
    for execution_id in &executions {
        project_execution_jobs_conn(
            conn,
            execution_id,
            &HashSet::new(),
            &HashSet::new(),
            ProjectionCause::ExplicitReopen,
            TransactionShare::Shared,
        )
        .await?;
    }
    Ok(lifted)
}

async fn execution_issue_id_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT issue_id FROM executions WHERE id = ?1",
            (execution_id,),
        )
        .await?;
    crate::storage::next_opt_text(&mut rows, 0).await
}

async fn load_sweep_jobs(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Vec<SweepJob>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT j.id, j.recipe_node_id, j.parent_job_id, j.status, j.issue_id,
                        j.project_id, j.completed_at, j.parent_tool_use_id,
                        {} AS thread_session
                 FROM jobs j WHERE j.execution_id = ?1",
                thread_session_sql()
            ),
            (execution_id,),
        )
        .await?;
    let mut jobs = Vec::new();
    while let Some(row) = rows.next().await? {
        let status: JobStatus = row
            .text(3)?
            .parse()
            .map_err(|e: String| DbError::internal(e))?;
        jobs.push(SweepJob {
            id: row.text(0)?,
            recipe_node_id: row.opt_text(1)?,
            parent_job_id: row.opt_text(2)?,
            status,
            issue_id: row.opt_text(4)?,
            project_id: row.text(5)?,
            parent_tool_use_id: row.opt_text(7)?,
            thread_session: row.i64(8)? != 0,
        });
    }
    Ok(jobs)
}

pub async fn write_job_status(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    from: &JobStatus,
    to: &JobStatus,
) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    match to {
        JobStatus::Running if *from == JobStatus::Pending => {
            conn.execute(
                "UPDATE jobs SET status = ?1, started_at = ?2, updated_at = ?3 WHERE id = ?4",
                params![to.to_string(), now, now, job_id],
            )
            .await?;
        }
        JobStatus::Complete | JobStatus::Failed | JobStatus::Cancelled => {
            conn.execute(
                "UPDATE jobs SET status = ?1, completed_at = ?2, updated_at = ?3 WHERE id = ?4",
                params![to.to_string(), now, now, job_id],
            )
            .await?;
            if *to == JobStatus::Cancelled && *from != JobStatus::Cancelled {
                let issue_status = {
                    let mut rows = conn
                        .query(
                            "SELECT i.status FROM jobs j JOIN issues i ON i.id = j.issue_id
                              WHERE j.id = ?1",
                            (job_id,),
                        )
                        .await?;
                    crate::storage::next_opt_text(&mut rows, 0).await?
                };
                super::snapshot_edit::close_job_sessions_conn(
                    conn,
                    job_id,
                    super::snapshot_edit::SessionCloseReason::for_issue_status(
                        issue_status.as_deref(),
                    ),
                    now,
                )
                .await?;
            }
        }
        _ => {
            conn.execute(
                "UPDATE jobs SET status = ?1, updated_at = ?2 WHERE id = ?3",
                params![to.to_string(), now, job_id],
            )
            .await?;
        }
    }
    let _ =
        cairn_db::stored_status::notifications::job_status_written(conn, job_id, &to.to_string())
            .await?;
    if frees_capacity(from, to) {
        conn.on_commit(cairn_db::admission_hint::evidence_changed);
    }
    Ok(())
}

pub(crate) fn frees_capacity(from: &JobStatus, to: &JobStatus) -> bool {
    let working = |status: &JobStatus| matches!(status, JobStatus::Pending | JobStatus::Running);
    (working(from) && !working(to)) || (!from.is_terminal() && to.is_terminal())
}

pub fn check_reachable(from: &JobStatus, to: &JobStatus, job_id: &str) {
    use JobStatus::*;
    let reachable = matches!(
        (from, to),
        (Pending, Running | Blocked | Failed | Complete | Idle)
            | (Running, Complete | Failed | Blocked | Pending | Idle)
            | (Blocked, Complete | Failed | Pending | Running | Idle)
            | (Complete, Running | Pending)
            | (Failed, Running | Pending)
            | (Idle, Running | Pending | Complete | Failed | Blocked)
            | (Pending | Running | Blocked | Idle, Cancelled)
            | (
                Cancelled,
                Pending | Running | Blocked | Idle | Complete | Failed
            )
    );
    if !reachable {
        log::warn!("job-status projection: unexpected transition {from} -> {to} for {job_id}");
    }
}

fn topo_order(node_ids: &[&str], control: &[(String, String)]) -> Vec<String> {
    let mut indeg: HashMap<&str, usize> = node_ids.iter().map(|id| (*id, 0usize)).collect();
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for (s, t) in control {
        if indeg.contains_key(s.as_str()) && indeg.contains_key(t.as_str()) {
            adj.entry(s.as_str()).or_default().push(t.as_str());
            *indeg.get_mut(t.as_str()).unwrap() += 1;
        }
    }
    let mut queue: VecDeque<&str> = node_ids
        .iter()
        .filter(|id| indeg.get(**id).copied().unwrap_or(0) == 0)
        .copied()
        .collect();
    let mut order: Vec<String> = Vec::new();
    while let Some(n) = queue.pop_front() {
        order.push(n.to_string());
        if let Some(ts) = adj.get(n) {
            for t in ts.clone() {
                let d = indeg.get_mut(t).unwrap();
                *d -= 1;
                if *d == 0 {
                    queue.push_back(t);
                }
            }
        }
    }
    for id in node_ids {
        if !order.iter().any(|o| o == id) {
            order.push((*id).to_string());
        }
    }
    order
}

pub async fn recompute_job_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<JobStatus> {
    let jobs_one = {
        let mut rows = conn
            .query(
                &format!(
                    "SELECT j.execution_id, j.recipe_node_id, j.status, j.parent_job_id,
                            j.agent_config_id, {} AS thread_session, j.issue_id
                     FROM jobs j WHERE j.id = ?1",
                    thread_session_sql()
                ),
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|row| {
                Ok::<_, DbError>((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                    row.i64(5)? != 0,
                    row.opt_text(6)?,
                ))
            })
            .transpose()?
    };
    let Some((
        execution_id,
        recipe_node_id,
        current_status,
        parent_job_id,
        agent_config_id,
        thread_session,
        issue_id,
    )) = jobs_one
    else {
        return Err(DbError::internal(format!("job not found: {job_id}")));
    };
    let current_status = current_status
        .parse::<JobStatus>()
        .map_err(DbError::internal)?;

    if current_status == JobStatus::Cancelled {
        if let Some(issue_id) = issue_id.as_deref() {
            if issue_is_terminal_conn(conn, issue_id).await?
                && is_resolution_cancel_conn(conn, job_id).await?
            {
                return derive_terminal_issue_status_conn(
                    conn,
                    job_id,
                    execution_id.as_deref(),
                    recipe_node_id.as_deref(),
                    &current_status,
                )
                .await;
            }
        }
        return Ok(current_status);
    }

    if thread_session && current_status.is_terminal() {
        return Ok(current_status);
    }

    if execution_id.is_none() && current_status.is_terminal() {
        return Ok(current_status);
    }

    if !thread_session {
        if let Some(issue_id) = issue_id.as_deref() {
            if issue_is_terminal_conn(conn, issue_id).await? {
                return derive_terminal_issue_status_conn(
                    conn,
                    job_id,
                    execution_id.as_deref(),
                    recipe_node_id.as_deref(),
                    &current_status,
                )
                .await;
            }
        }
    }

    if execution_id.is_none()
        && (parent_job_id.is_some() || agent_config_id.as_deref() == Some("workflow"))
    {
        return Ok(current_status);
    }

    let cache = StatementCache::new(conn);
    let turn = turn_facts_with(&cache, job_id).await?;

    if thread_session {
        return Ok(if job_work_live(&cache, job_id, &turn).await? {
            JobStatus::Running
        } else {
            JobStatus::Idle
        });
    }

    if execution_id.is_none() {
        return Ok(if job_work_live(&cache, job_id, &turn).await? {
            JobStatus::Running
        } else {
            JobStatus::Idle
        });
    }

    let execution_id = execution_id
        .ok_or_else(|| DbError::internal(format!("job has no execution_id: {job_id}")))?;
    let recipe_node_id = recipe_node_id
        .ok_or_else(|| DbError::internal(format!("job has no recipe_node_id: {job_id}")))?;

    derive_node_job_status_conn(conn, job_id, &execution_id, &recipe_node_id).await
}

#[derive(Debug, Default)]
pub struct RecomputeOutcome {
    pub changes: Vec<JobStatusChange>,
    pub newly_terminal_issue_ids: Vec<String>,
    pub issue_id: Option<String>,
    pub project_id: Option<String>,
}

pub async fn recompute_execution_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    claimed_launch_job_ids: &HashSet<String>,
) -> DbResult<RecomputeOutcome> {
    sweep_execution_jobs_conn(conn, execution_id, claimed_launch_job_ids, &HashSet::new()).await
}

pub async fn sweep_execution_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    claimed_launch_job_ids: &HashSet<String>,
    settle_job_ids: &HashSet<String>,
) -> DbResult<RecomputeOutcome> {
    project_execution_jobs_conn(
        conn,
        execution_id,
        claimed_launch_job_ids,
        settle_job_ids,
        ProjectionCause::Live,
        TransactionShare::Shared,
    )
    .await
}

#[derive(Clone, Copy)]
enum ProjectionCause {
    Live,
    QuietRepair,
    ExplicitReopen,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TransactionShare {
    Alone,
    Shared,
}

async fn project_execution_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    claimed_launch_job_ids: &HashSet<String>,
    settle_job_ids: &HashSet<String>,
    cause: ProjectionCause,
    share: TransactionShare,
) -> DbResult<RecomputeOutcome> {
    let quiet_repair = matches!(cause, ProjectionCause::QuietRepair);
    let Some(snapshot) = load_projectable_snapshot_conn(conn, execution_id).await? else {
        return Ok(RecomputeOutcome::default());
    };
    let all_nodes_db = snapshot_nodes_to_db(&snapshot);
    let all_edges_db = snapshot_edges_to_db(&snapshot);
    let node_map_db: HashMap<&str, &DbRecipeNode> =
        all_nodes_db.iter().map(|n| (n.id.as_str(), n)).collect();

    let control: Vec<(String, String)> = snapshot
        .recipe
        .edges
        .iter()
        .filter(|e| e.edge_type.to_string() == "control")
        .map(|e| (e.source_node_id.clone(), e.target_node_id.clone()))
        .collect();

    let cache = StatementCache::new(conn);
    let jobs = load_sweep_jobs(conn, execution_id).await?;
    let impossible =
        dependency_impossible_nodes(&cache, execution_id, &snapshot, claimed_launch_job_ids)
            .await?;
    let mut node_jobs: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, j) in jobs.iter().enumerate() {
        if let Some(nid) = &j.recipe_node_id {
            node_jobs.entry(nid.clone()).or_default().push(i);
        }
    }
    let mut status: HashMap<String, JobStatus> = jobs
        .iter()
        .map(|j| (j.id.clone(), j.status.clone()))
        .collect();

    let node_ids: Vec<&str> = snapshot
        .recipe
        .nodes
        .iter()
        .map(|n| n.id.as_str())
        .collect();
    let order = topo_order(&node_ids, &control);

    let (issue_id, project_id) = execution_placement_conn(conn, execution_id).await?;
    let issue_terminal = match issue_id.as_deref() {
        Some(issue_id) => issue_is_terminal_conn(conn, issue_id).await?,
        None => false,
    };

    let mut changes = Vec::new();

    for j in jobs.iter().filter(|job| job.thread_session) {
        if j.status.is_terminal() {
            continue;
        }
        let turn = turn_facts_with(&cache, &j.id).await?;
        let derived = if job_work_live(&cache, &j.id, &turn).await?
            || claimed_launch_job_ids.contains(&j.id)
        {
            JobStatus::Running
        } else {
            JobStatus::Idle
        };
        let current = status
            .get(&j.id)
            .cloned()
            .unwrap_or_else(|| j.status.clone());
        if derived != current {
            check_reachable(&current, &derived, &j.id);
            write_job_status(conn, &j.id, &current, &derived).await?;
            status.insert(j.id.clone(), derived.clone());
            changes.push(JobStatusChange::for_sweep_job(
                j,
                current,
                derived,
                ChangeCause::Derived,
                None,
            ));
        }
    }

    let mut visited: HashSet<usize> = HashSet::new();
    for node_id in &order {
        let Some(idxs) = node_jobs.get(node_id).cloned() else {
            continue;
        };
        for i in idxs {
            visited.insert(i);
            let j = &jobs[i];
            if j.thread_session {
                continue;
            }
            if j.status == JobStatus::Cancelled
                && !(issue_terminal && is_resolution_cancel_conn(conn, &j.id).await?)
            {
                continue;
            }
            let upstream_failed = impossible.contains(node_id);

            let gathered = node_job_facts(
                &cache,
                &j.id,
                execution_id,
                &snapshot,
                node_id,
                &all_edges_db,
                &node_map_db,
                upstream_failed,
            )
            .await?;
            let current = status
                .get(&j.id)
                .cloned()
                .unwrap_or_else(|| j.status.clone());

            let (derived, cause) = if issue_terminal || settle_job_ids.contains(&j.id) {
                (
                    settle_for_terminal_issue(derive_job_status(&gathered.at_terminal_issue())),
                    if issue_terminal {
                        ChangeCause::IssueResolved
                    } else {
                        ChangeCause::Repaired
                    },
                )
            } else {
                let derived = derive_job_status(&gathered.facts);
                if current == JobStatus::Running
                    && derived == JobStatus::Pending
                    && claimed_launch_job_ids.contains(&j.id)
                {
                    continue;
                }
                let cause = if derived == JobStatus::Failed
                    && upstream_failed
                    && !gathered.facts.turn_failed
                {
                    ChangeCause::InheritedFailure
                } else {
                    ChangeCause::Derived
                };
                (derived, cause)
            };
            if derived != current {
                let blocked_reason = missing_output_reason(
                    &derived,
                    &gathered.facts,
                    gathered.required_artifact_name.as_deref(),
                );
                check_reachable(&current, &derived, &j.id);
                write_job_status(conn, &j.id, &current, &derived).await?;
                status.insert(j.id.clone(), derived.clone());
                changes.push(JobStatusChange::for_sweep_job(
                    j,
                    current,
                    derived,
                    cause,
                    blocked_reason,
                ));
            }
        }
    }

    if issue_terminal || !settle_job_ids.is_empty() {
        for (i, j) in jobs.iter().enumerate() {
            if visited.contains(&i) || j.thread_session {
                continue;
            }
            if !issue_terminal && !settle_job_ids.contains(&j.id) {
                continue;
            }
            if j.status == JobStatus::Cancelled
                && !(issue_terminal && is_resolution_cancel_conn(conn, &j.id).await?)
            {
                continue;
            }
            let current = status
                .get(&j.id)
                .cloned()
                .unwrap_or_else(|| j.status.clone());
            let derived = node_less_terminal_status_conn(conn, &j.id, &current).await?;
            if derived != current {
                check_reachable(&current, &derived, &j.id);
                write_job_status(conn, &j.id, &current, &derived).await?;
                status.insert(j.id.clone(), derived.clone());
                changes.push(JobStatusChange::for_sweep_job(
                    j,
                    current,
                    derived,
                    if issue_terminal {
                        ChangeCause::IssueResolved
                    } else {
                        ChangeCause::Repaired
                    },
                    None,
                ));
            }
        }
    }

    if share == TransactionShare::Alone && changes.is_empty() {
        crate::transitions::outcome::recompute_execution_status_if_changed_conn(conn, execution_id)
            .await?;
    } else {
        recompute_execution_status_conn(conn, execution_id).await?;
    }
    let mut newly_terminal_issue_ids = Vec::new();
    if let Some(issue_id) = issue_id.as_deref() {
        let status_write = if matches!(cause, ProjectionCause::ExplicitReopen) {
            crate::transitions::outcome::recompute_issue_status_after_unresolve_conn(conn, issue_id)
                .await?
        } else {
            recompute_issue_status_conn(conn, issue_id).await?
        };
        if status_write.became_terminal {
            newly_terminal_issue_ids.push(issue_id.to_string());
        }
    }

    if quiet_repair {
        for change in &mut changes {
            change.cause = ChangeCause::Repaired;
        }
        if let Some(issue_id) = issue_id.as_deref() {
            conn.execute(
                "UPDATE issues SET quiet_failure_generation = resolution_generation
                 WHERE id = ?1 AND status = 'failed'",
                (issue_id,),
            )
            .await?;
        }
        newly_terminal_issue_ids.clear();
    }
    Ok(RecomputeOutcome {
        changes,
        newly_terminal_issue_ids,
        issue_id,
        project_id,
    })
}

async fn load_projectable_snapshot_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<crate::models::ExecutionSnapshot>> {
    match load_execution_snapshot_conn(conn, execution_id).await {
        Ok(snapshot) => Ok(Some(snapshot)),
        Err(DbError::Row(error)) => {
            log::warn!("Preserving execution {execution_id}: cannot derive its snapshot: {error}");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

async fn execution_placement_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<(Option<String>, Option<String>)> {
    let mut rows = conn
        .query(
            "SELECT e.issue_id, COALESCE(e.project_id, i.project_id)
             FROM executions e LEFT JOIN issues i ON i.id = e.issue_id
             WHERE e.id = ?1",
            (execution_id,),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok((row.opt_text(0)?, row.opt_text(1)?)),
        None => Ok((None, None)),
    }
}

pub async fn reduce_delegated_child_job_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<JobStatus>> {
    reduce_delegated_child_job_with_caller_gone_conn(conn, job_id, false).await
}

pub async fn reduce_delegated_child_job_with_caller_gone_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    caller_gone: bool,
) -> DbResult<Option<JobStatus>> {
    let row = {
        let mut rows = conn
            .query(
                "SELECT recipe_node_id, parent_job_id, status, execution_id, agent_config_id
                 FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|r| {
                Ok::<_, DbError>((
                    r.opt_text(0)?,
                    r.opt_text(1)?,
                    r.text(2)?,
                    r.opt_text(3)?,
                    r.opt_text(4)?,
                ))
            })
            .transpose()?
    };
    let Some((recipe_node_id, parent_job_id, status_str, execution_id, agent_config_id)) = row
    else {
        return Ok(None);
    };
    if recipe_node_id.is_some() {
        return Ok(None);
    }
    let is_standalone_workflow =
        parent_job_id.is_none() && agent_config_id.as_deref() == Some("workflow");
    if parent_job_id.is_none() && !is_standalone_workflow {
        return Ok(None);
    }
    let current: JobStatus = status_str.parse().map_err(DbError::internal)?;
    if matches!(
        current,
        JobStatus::Complete | JobStatus::Failed | JobStatus::Cancelled
    ) {
        return Ok(None);
    }

    let Some(required_name) = node_less_required_artifact_conn(conn, job_id).await? else {
        return Ok(None);
    };
    let requires_output = true;
    let cache = StatementCache::new(conn);
    let artifact_present = artifact_fact(&cache, job_id, Some(&required_name))
        .await?
        .is_some();
    let turn = turn_facts_with(&cache, job_id).await?;
    let packet = match execution_id.as_deref() {
        Some(execution_id) => {
            crate::delegated_packets::find_by_result_job(conn, execution_id, job_id).await?
        }
        None => None,
    };
    let no_turn = {
        let mut rows = conn
            .query("SELECT 1 FROM turns WHERE job_id = ?1 LIMIT 1", (job_id,))
            .await?;
        rows.next().await?.is_none()
    };
    if turn.work_state.is_none() && !no_turn {
        return Ok(None);
    }
    if no_turn && !is_standalone_workflow && packet.is_none() {
        return Ok(None);
    }
    let output_abandoned = output_abandoned_fact(&cache, job_id).await?;
    let detached = has_live_detached_batch(&cache, job_id).await?;
    let facts = if no_turn {
        if detached || has_active_run(&cache, job_id).await? {
            return Ok(None);
        }
        let run_status = latest_run_status_conn(conn, job_id).await?;
        let run_terminal = run_status
            .as_deref()
            .is_some_and(is_terminal_run_status_str);
        let unstarted_caller_gone = run_status.is_none() && caller_gone && packet.is_some();
        if !run_terminal && !unstarted_caller_gone {
            return Ok(None);
        }
        JobFacts {
            dag_ready: true,
            upstream_failed: false,
            live_turn: false,
            turn_failed: unstarted_caller_gone || !artifact_present,
            turn_complete: !unstarted_caller_gone && artifact_present,
            turn_truncated: false,
            checkpoint: CheckpointGate::None,
            resolution: Resolution::Pending,
            requires_output,
            artifact_present,
            output_abandoned,
            long_running: false,
            delivery: false,
        }
    } else {
        JobFacts {
            dag_ready: true,
            upstream_failed: false,
            live_turn: turn.live() || detached,
            turn_failed: matches!(turn.work_state, Some(TurnState::Failed)),
            turn_complete: matches!(turn.work_state, Some(TurnState::Complete)),
            turn_truncated: turn.work_truncated(),
            checkpoint: CheckpointGate::None,
            resolution: Resolution::Pending,
            requires_output,
            artifact_present,
            output_abandoned,
            long_running: false,
            delivery: false,
        }
    };
    let derived = derive_job_status(&facts);
    if !matches!(derived, JobStatus::Complete | JobStatus::Failed) || derived == current {
        return Ok(None);
    }
    check_reachable(&current, &derived, job_id);
    if no_turn && derived == JobStatus::Failed {
        let run = {
            let mut rows = conn.query(
                "SELECT id, status FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (job_id,),
            ).await?;
            rows.next()
                .await?
                .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?)))
                .transpose()?
        };
        if let Some((run_id, status)) = run {
            let cause = if status == "crashed" {
                "never started a turn; its run crashed"
            } else {
                "never started a turn; its run ended without its required result"
            };
            cairn_db::storage::record_run_failure_conn(conn, &run_id, None, cause, false).await?;
        }
    }
    write_job_status(conn, job_id, &current, &derived).await?;
    if let (Some(execution_id), Some(packet)) = (execution_id.as_deref(), packet.as_ref()) {
        crate::delegated_packets::update(
            conn,
            execution_id,
            &packet.id,
            &crate::delegated_packets::PacketChange {
                status: Some(if derived == JobStatus::Complete {
                    crate::models::DelegatedStatus::Completed
                } else {
                    crate::models::DelegatedStatus::Failed
                }),
                ..Default::default()
            },
        )
        .await?;
    }
    if let (true, Some(execution_id)) = (is_standalone_workflow, execution_id.as_deref()) {
        recompute_execution_status_conn(conn, execution_id).await?;
        if let Some(issue_id) = execution_issue_id_conn(conn, execution_id).await? {
            recompute_issue_status_conn(conn, &issue_id).await?;
        }
    }
    Ok(Some(derived))
}

pub fn recompute_job(runtime: &WorkflowRuntime, job_id: &str) -> Result<(), String> {
    let owning_db = runtime.database(WorkflowOwner::Job(job_id))?;
    let db = owning_db.clone();
    let job_id_owned = job_id.to_string();
    let execution_id = run_advancement_db(async move {
        db.query_opt_text(
            "SELECT execution_id FROM jobs WHERE id = ?1",
            (job_id_owned,),
        )
        .await
        .map_err(|e| e.to_string())
    })?;

    if let Some(execution_id) = execution_id {
        return recompute_execution_jobs(runtime, &execution_id);
    }

    let db = owning_db;
    let job_id = job_id.to_string();
    let changed = run_advancement_db({
        let db = db.clone();
        let job_id = job_id.clone();
        async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                        .await?;
                    let current = rows
                        .next()
                        .await?
                        .ok_or_else(|| DbError::internal(format!("job not found: {job_id}")))?
                        .text(0)?
                        .parse::<JobStatus>()
                        .map_err(DbError::internal)?;
                    let derived = recompute_job_status_conn(conn, &job_id).await?;
                    if current == derived {
                        return Ok(false);
                    }
                    check_reachable(&current, &derived, &job_id);
                    write_job_status(conn, &job_id, &current, &derived).await?;
                    Ok(true)
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    if changed {
        let payload = run_advancement_db({
            let db = db.clone();
            let job_id = job_id.clone();
            async move {
                Ok::<_, String>(
                    cairn_db::changes::job_db_change_for_id(&db, &job_id, "update").await,
                )
            }
        })?;
        let _ = runtime.emitter.emit("db-change", payload);
    }
    Ok(())
}

pub fn reduce_delegated_child_job(
    runtime: &WorkflowRuntime,
    job_id: &str,
) -> Result<Option<JobStatus>, String> {
    let db = runtime.database(WorkflowOwner::Job(job_id))?;
    let job_id_owned = job_id.to_string();
    let (derived, changes) = run_advancement_db(async move {
        let derived = db
            .write(|conn| {
                let job_id = job_id_owned.clone();
                Box::pin(async move { reduce_delegated_child_job_conn(conn, &job_id).await })
            })
            .await
            .map_err(|e| e.to_string())?;
        let mut changes = Vec::new();
        if derived.is_some() {
            changes
                .push(cairn_db::changes::job_db_change_for_id(&db, &job_id_owned, "update").await);
            if let Some(scope) = cairn_db::changes::load_job_scope(&db, &job_id_owned).await {
                if let Some(execution_id) = scope.execution_id.as_deref() {
                    changes.push(cairn_db::changes::execution_db_change_ids(
                        "update",
                        execution_id,
                        scope.issue_id.as_deref(),
                        &scope.project_id,
                    ));
                }
            }
        }
        Ok::<_, String>((derived, changes))
    })?;
    for change in changes {
        let _ = runtime.emitter.emit("db-change", change);
    }
    Ok(derived)
}

pub async fn heal_stuck_delegated_children(runtime: &WorkflowRuntime) {
    let mut stuck: Vec<String> = Vec::new();
    for db in runtime.host.databases().await {
        match db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT j.id, j.execution_id, EXISTS (
                                   SELECT 1 FROM jobs pj
                                   JOIN turns pt ON pt.id = pj.current_turn_id
                                   WHERE pj.id = j.parent_job_id
                                     AND (
                                       (pt.state = 'yielded' AND pt.yield_reason = 'dependency_wait')
                                       OR (pt.state = 'pending' AND pt.start_reason = 'dependency_unblock')
                                     )
                               )
                             FROM jobs j
                             WHERE j.parent_job_id IS NOT NULL
                               AND j.recipe_node_id IS NULL
                               AND j.status IN ('running', 'pending', 'blocked')
                               AND EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id)
                               AND EXISTS (
                                   SELECT 1 FROM runs r
                                   WHERE r.job_id = j.id
                                     AND r.status IN ('exited', 'failed', 'crashed')
                                     AND r.id = (
                                         SELECT id FROM runs
                                         WHERE job_id = j.id
                                         ORDER BY created_at DESC, rowid DESC LIMIT 1
                                     )
                               )",
                            (),
                        )
                        .await?;
                    let mut candidates = Vec::new();
                    while let Some(row) = rows.next().await? {
                        candidates.push((row.text(0)?, row.opt_text(1)?, row.i64(2)? != 0));
                    }
                    drop(rows);
                    let mut out = Vec::new();
                    for (job_id, execution_id, parent_parked) in candidates {
                        let packet_less = match execution_id.as_deref() {
                            Some(execution_id) => {
                                crate::delegated_packets::find_by_result_job(
                                    conn,
                                    execution_id,
                                    &job_id,
                                )
                                .await?
                                .is_none()
                            }
                            None => true,
                        };
                        if parent_parked || packet_less {
                            out.push(job_id);
                        }
                    }
                    Ok(out)
                })
            })
            .await
        {
            Ok(mut ids) => stuck.append(&mut ids),
            Err(e) => {
                log::warn!(
                    "heal_stuck_delegated_children: candidate scan failed on a database: {e}"
                )
            }
        }
    }
    if stuck.is_empty() {
        return;
    }
    let mut healed = 0usize;
    for job_id in stuck {
        match reduce_delegated_child_job(runtime, &job_id) {
            Ok(Some(status)) => {
                healed += 1;
                if let Err(e) = runtime
                    .host
                    .resume_parent(&job_id, crate::runtime::ParentResume::Live)
                {
                    log::warn!(
                        "heal: resume after terminalizing stuck child {job_id} as {status} failed: {e}"
                    );
                }
            }
            Ok(None) => {}
            Err(e) => log::warn!("heal: reduce of stuck delegated child {job_id} failed: {e}"),
        }
    }
    if healed > 0 {
        log::info!("Healed {healed} stuck node-less delegated child job(s) on startup");
    }
}

pub async fn heal_parked_parents(runtime: &WorkflowRuntime) -> usize {
    let mut parked: Vec<(String, String)> = Vec::new();
    for db in runtime.host.databases().await {
        let scan = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT pj.id, MIN(p.result_artifact_job_id)
                             FROM jobs pj
                             JOIN turns pt ON pt.id = pj.current_turn_id
                             JOIN delegated_packets p
                               ON p.execution_id = pj.execution_id
                              AND p.parent_job_id = pj.id AND p.parent_turn_id = pt.id
                             LEFT JOIN jobs cj ON cj.id = p.result_artifact_job_id
                             WHERE pj.status IN ('pending', 'running', 'blocked', 'idle')
                               AND pt.state = 'yielded' AND pt.yield_reason = 'dependency_wait'
                               AND COALESCE(json_extract(p.spec, '$.background'), 0) = 0
                             GROUP BY pj.id, json_extract(p.spec, '$.origin')
                             HAVING SUM(CASE WHEN cj.status IN ('complete', 'failed', 'cancelled')
                                             THEN 0 ELSE 1 END) = 0",
                            (),
                        )
                        .await?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next().await? {
                        out.push((row.text(0)?, row.text(1)?));
                    }
                    Ok(out)
                })
            })
            .await;
        match scan {
            Ok(mut found) => parked.append(&mut found),
            Err(error) => log::warn!("heal_parked_parents: candidate scan failed: {error}"),
        }
    }
    for (parent_job_id, child_job_id) in &parked {
        log::info!(
            "Parent {parent_job_id} is parked on delegated children that have all finished; resuming it through {child_job_id}"
        );
        if let Err(error) = runtime
            .host
            .resume_parent(child_job_id, crate::runtime::ParentResume::Repair)
        {
            log::warn!("heal: resume of parked parent {parent_job_id} failed: {error}");
        }
    }
    parked.len()
}

pub async fn heal_failed_dependencies_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    claimed_launch_job_ids: &HashSet<String>,
) -> DbResult<RecomputeOutcome> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT 1 FROM executions e WHERE e.id = ?1 AND e.started_at IS NOT NULL
             AND e.lifecycle = 'canonical' AND ",
                cairn_db::live_execution_sql!(),
                " AND NOT (",
                cairn_db::gated_unreleased_sql!(),
                ")"
            ),
            (execution_id,),
        )
        .await?;
    if rows.next().await?.is_none() {
        return Ok(RecomputeOutcome::default());
    }
    let Some(snapshot) = load_projectable_snapshot_conn(conn, execution_id).await? else {
        return Ok(RecomputeOutcome::default());
    };
    let failure =
        dependency_failure_analysis_conn(conn, execution_id, &snapshot, claimed_launch_job_ids)
            .await?;
    let jobs = load_sweep_jobs(conn, execution_id).await?;
    if !jobs.iter().any(|job| {
        job.status == JobStatus::Pending
            && job
                .recipe_node_id
                .as_ref()
                .is_some_and(|id| failure.impossible_nodes.contains(id))
    }) {
        return Ok(RecomputeOutcome::default());
    }
    let cause = if failure.has_unprojected_failure {
        ProjectionCause::Live
    } else {
        ProjectionCause::QuietRepair
    };
    project_execution_jobs_conn(
        conn,
        execution_id,
        claimed_launch_job_ids,
        &HashSet::new(),
        cause,
        TransactionShare::Shared,
    )
    .await
}

pub async fn heal_failed_dependencies(runtime: &WorkflowRuntime) {
    const PAGE_SIZE: u32 = 32;
    const MAX_PAGES: usize = 8;
    static CURSORS: std::sync::OnceLock<std::sync::Mutex<HashMap<std::path::PathBuf, String>>> =
        std::sync::OnceLock::new();
    let cursors = CURSORS.get_or_init(Default::default);
    let claimed = runtime.host.claimed_launch_job_ids();
    for db in runtime.host.databases().await {
        let key = db.path().to_path_buf();
        let mut after = cursors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned()
            .unwrap_or_default();
        for _ in 0..MAX_PAGES {
            let candidates =
                match cairn_db::storage::failed_dependency_candidates(&db, &after, PAGE_SIZE).await
                {
                    Ok(ids) => ids,
                    Err(error) => {
                        log::warn!("Failed-dependency candidate scan failed: {error}");
                        break;
                    }
                };
            if candidates.is_empty() {
                after.clear();
                break;
            }
            let full_page = candidates.len() == PAGE_SIZE as usize;
            for execution_id in candidates {
                after = execution_id.clone();
                // WHY: Serialize, so this repair queues behind the execution's live sweeps
                // instead of racing them.
                let turn = runtime
                    .sweeps
                    .enter(db.path(), &execution_id, super::Admission::Serialize)
                    .await;
                let result = db
                    .write(|conn| {
                        let execution_id = execution_id.clone();
                        let claimed = claimed.clone();
                        Box::pin(async move {
                            heal_failed_dependencies_conn(conn, &execution_id, &claimed).await
                        })
                    })
                    .await;
                drop(turn);
                match result {
                    Ok(outcome) => {
                        if let Err(error) =
                            publish_recompute_outcome(runtime, &execution_id, outcome)
                        {
                            log::warn!("Could not publish settlement of {execution_id}: {error}");
                        }
                    }
                    Err(error) => log::warn!("Could not heal {execution_id}: {error}"),
                }
            }
            if !full_page {
                after.clear();
                break;
            }
        }
        cursors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, after);
    }
}

pub fn recompute_execution_jobs(
    runtime: &WorkflowRuntime,
    execution_id: &str,
) -> Result<(), String> {
    sweep_execution_jobs(runtime, execution_id, HashSet::new()).map(|_| ())
}

pub fn repair_owed_sweeps(runtime: &WorkflowRuntime) -> usize {
    runtime.sweeps.report();
    let owed = runtime.sweeps.owed_executions();
    for execution_id in &owed {
        if let Err(error) = recompute_execution_jobs(runtime, execution_id) {
            log::warn!("Repair sweep of {execution_id} failed: {error}");
        }
    }
    owed.len()
}

pub(super) fn enter_sweep(
    runtime: &WorkflowRuntime,
    db: &LocalDb,
    execution_id: &str,
    admission: super::Admission,
) -> Result<Option<super::sweep_gate::SweepGuard>, String> {
    let sweeps = runtime.sweeps.clone();
    let path = db.path().to_path_buf();
    let execution_id = execution_id.to_owned();
    run_advancement_db(async move { Ok(sweeps.enter(&path, &execution_id, admission).await) })
}

pub fn settle_stranded_jobs(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    settle_job_ids: &HashSet<String>,
) -> Result<Vec<JobStatusChange>, String> {
    // WHY: boot repair holds no launch lock, so these parents resume inline
    // before this returns; publishing leaves them to this caller.
    let changes = sweep_execution_jobs(runtime, execution_id, settle_job_ids.clone())?;
    for change in changes
        .iter()
        .filter(|change| settle_job_ids.contains(&change.job_id))
    {
        if let Some(mode) = change.parent_resume() {
            if let Err(error) = runtime.host.resume_parent(&change.job_id, mode) {
                log::warn!(
                    "Repair delivery for stranded job {} failed: {error}",
                    change.job_id
                );
            }
        }
    }
    Ok(changes)
}

fn sweep_execution_jobs(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    settle_job_ids: HashSet<String>,
) -> Result<Vec<JobStatusChange>, String> {
    let execution_id_owned = execution_id.to_string();
    let db = runtime.database(WorkflowOwner::Execution(&execution_id_owned))?;
    let admission = if settle_job_ids.is_empty() {
        super::Admission::Coalesce
    } else {
        super::Admission::Serialize
    };
    let Some(turn) = enter_sweep(runtime, &db, execution_id, admission)? else {
        return Ok(Vec::new());
    };
    // WHY: read after admission so the launch claims are current when the sweep begins.
    let claimed_launch_job_ids = runtime.host.claimed_launch_job_ids();
    let settling = settle_job_ids.clone();
    let outcome = run_advancement_db(async move {
        db.write(|conn| {
            let execution_id = execution_id_owned.clone();
            let claimed_launch_job_ids = claimed_launch_job_ids.clone();
            let settle_job_ids = settling.clone();
            Box::pin(async move {
                project_execution_jobs_conn(
                    conn,
                    &execution_id,
                    &claimed_launch_job_ids,
                    &settle_job_ids,
                    ProjectionCause::Live,
                    TransactionShare::Alone,
                )
                .await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })?;

    // WHY: released before publishing, which can recompute this execution again
    // and would otherwise wait on its own turn.
    let completion = turn.committed();
    let changes = publish_outcome(runtime, execution_id, outcome, &settle_job_ids);
    runtime.host.execution_swept(execution_id);
    completion.published();
    changes
}

pub(super) fn publish_recompute_outcome(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    outcome: RecomputeOutcome,
) -> Result<Vec<JobStatusChange>, String> {
    publish_outcome(runtime, execution_id, outcome, &HashSet::new())
}

fn publish_outcome(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    outcome: RecomputeOutcome,
    resumed_by_caller: &HashSet<String>,
) -> Result<Vec<JobStatusChange>, String> {
    if outcome.changes.is_empty() && outcome.newly_terminal_issue_ids.is_empty() {
        return Ok(outcome.changes);
    }

    runtime.host.projection_changed(execution_id, &outcome);
    for change in &outcome.changes {
        if resumed_by_caller.contains(&change.job_id) {
            continue;
        }
        if let Some(mode) = change.parent_resume() {
            dispatch_parent_resume(runtime, &change.job_id, mode);
        }
    }
    let advance = outcome
        .changes
        .iter()
        .any(|change| change.is_announced() && change.to == JobStatus::Complete);

    if advance {
        let runtime = runtime.clone();
        let execution_id = execution_id.to_owned();
        if let Err(error) =
            run_advancement_db(async move { runtime.enqueue_advance(&execution_id).await })
        {
            log::error!("Failed to enqueue advance_dag outbox entry: {error}");
        }
    }

    Ok(outcome.changes)
}

fn dispatch_parent_resume(
    runtime: &WorkflowRuntime,
    job_id: &str,
    mode: crate::runtime::ParentResume,
) {
    let runtime = runtime.clone();
    let thread_job_id = job_id.to_string();
    // WHY: the resume may launch the parent's next turn, and a recompute can run
    // under locks that launch also takes. The resume's anchor claim makes a race
    // with an explicit resume deliver once.
    let spawned = std::thread::Builder::new()
        .name("settled-child-resume".to_string())
        .spawn(move || {
            if let Err(error) = runtime.host.resume_parent(&thread_job_id, mode) {
                log::warn!("Failed to resume the parent of settled job {thread_job_id}: {error}");
            }
        });
    if let Err(error) = spawned {
        log::error!("Could not resume the parent of settled job {job_id}: {error}");
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn artifact_fact_for_test(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    required_name: Option<&str>,
) -> DbResult<Option<bool>> {
    artifact_fact(&StatementCache::new(conn), job_id, required_name).await
}

#[cfg(test)]
mod gate_tests {
    use super::*;
    use crate::models::{AgentNodeConfig, ConfirmPolicy, NodePosition, SchemaConfig};

    fn agent_node(output_schema: Option<SchemaConfig>) -> RecipeNode {
        RecipeNode {
            id: "n".to_string(),
            node_type: RecipeNodeType::Agent,
            name: "Agent".to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: Some(AgentNodeConfig {
                rounds: None,
                agent_config_id: Some("planner".to_string()),
                models: None,
                constraints: Default::default(),
                output_schema,
                git_config: None,
            }),
            action_config: None,
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    #[test]
    fn a_job_ending_from_any_live_status_frees_capacity() {
        use JobStatus::*;
        for from in [Pending, Running, Blocked, Idle] {
            for to in [Complete, Failed, Cancelled] {
                assert!(frees_capacity(&from, &to), "{from} -> {to}");
            }
        }
        assert!(frees_capacity(&Running, &Blocked), "leaving the fleet");
        assert!(!frees_capacity(&Blocked, &Idle), "still an open child");
        assert!(!frees_capacity(&Failed, &Cancelled), "already ended");
        assert!(
            !frees_capacity(&Blocked, &Running),
            "a resume frees nothing"
        );
    }

    #[test]
    fn a_truncated_turn_is_settled_so_a_warm_run_does_not_pin_it_running() {
        for reason in [
            crate::models::TurnEndReason::WatchdogRecovery,
            crate::models::TurnEndReason::ProviderInterrupt,
        ] {
            let turn = TurnFacts {
                work_state: Some(TurnState::Interrupted),
                work_end_reason: Some(reason),
                ..Default::default()
            };
            assert!(turn.latest_turn_settled());
            assert!(!turn.work_live(true));
            assert!(turn.work_truncated());
        }
        let claimed = TurnFacts {
            work_state: Some(TurnState::Interrupted),
            work_end_reason: Some(crate::models::TurnEndReason::WatchdogRecovery),
            awaiting_watchdog_recovery: true,
            ..Default::default()
        };
        assert!(claimed.live());
        assert!(claimed.work_live(false));
        let handed_over = TurnFacts {
            work_state: Some(TurnState::Interrupted),
            work_end_reason: Some(crate::models::TurnEndReason::WatchdogRecovery),
            restart_resume_owed: true,
            ..Default::default()
        };
        assert!(!handed_over.latest_turn_settled());
        assert!(!handed_over.work_truncated());
        assert!(!handed_over.live());
        assert!(!handed_over.work_live(false));
        let stopped = TurnFacts {
            work_state: Some(TurnState::Interrupted),
            work_end_reason: Some(crate::models::TurnEndReason::UserStop),
            ..Default::default()
        };
        assert!(!stopped.latest_turn_settled());
        assert!(stopped.work_live(true));
    }

    #[test]
    fn provider_yield_is_live_work_without_an_authoritative_outcome() {
        let turn = TurnFacts {
            work_state: Some(TurnState::Yielded),
            ..Default::default()
        };
        assert!(!turn.latest_turn_settled());
        for active_run in [false, true] {
            let facts = JobFacts {
                dag_ready: true,
                upstream_failed: false,
                live_turn: turn.work_live(active_run),
                turn_failed: matches!(turn.work_state, Some(TurnState::Failed)),
                turn_complete: matches!(turn.work_state, Some(TurnState::Complete)),
                turn_truncated: turn.work_truncated(),
                checkpoint: CheckpointGate::None,
                resolution: Resolution::Confirmed,
                requires_output: true,
                artifact_present: true,
                output_abandoned: false,
                long_running: false,
                delivery: false,
            };
            assert_eq!(derive_job_status(&facts), JobStatus::Running);
        }
    }

    #[test]
    fn top_level_terminal_job_fires_job_ended() {
        let change = JobStatusChange {
            job_id: "job-1".to_string(),
            from: JobStatus::Running,
            to: JobStatus::Complete,
            issue_id: Some("issue-1".to_string()),
            project_id: "project-1".to_string(),
            parent_job_id: None,
            parent_tool_use_id: None,
            blocked_reason: None,
            cause: ChangeCause::Derived,
        };

        assert!(change.fires_job_ended());
    }

    #[test]
    fn delegated_child_terminal_job_does_not_fire_job_ended() {
        let change = JobStatusChange {
            job_id: "job-1".to_string(),
            from: JobStatus::Running,
            to: JobStatus::Complete,
            issue_id: Some("issue-1".to_string()),
            project_id: "project-1".to_string(),
            parent_job_id: Some("parent-1".to_string()),
            parent_tool_use_id: None,
            blocked_reason: None,
            cause: ChangeCause::Derived,
        };

        assert!(!change.fires_job_ended());
    }

    #[test]
    fn missing_output_block_does_not_emit_lifecycle_message() {
        let owed = |turn_complete: bool, turn_truncated: bool| JobFacts {
            dag_ready: true,
            upstream_failed: false,
            live_turn: false,
            turn_failed: false,
            turn_complete,
            turn_truncated,
            checkpoint: CheckpointGate::None,
            resolution: Resolution::Pending,
            requires_output: true,
            artifact_present: false,
            output_abandoned: false,
            long_running: false,
            delivery: false,
        };
        for (case, facts) in [
            ("complete", owed(true, false)),
            ("truncated", owed(false, true)),
        ] {
            let derived = derive_job_status(&facts);
            assert_eq!(derived, JobStatus::Blocked, "{case}");
            let blocked_reason = missing_output_reason(&derived, &facts, Some("create-pr"));
            let change = JobStatusChange {
                job_id: "job-1".to_string(),
                from: JobStatus::Running,
                to: derived,
                issue_id: Some("issue-1".to_string()),
                project_id: "project-1".to_string(),
                parent_job_id: None,
                parent_tool_use_id: None,
                blocked_reason,
                cause: ChangeCause::Derived,
            };
            assert!(!change.emits_blocked_lifecycle_message(), "{case}");
        }
    }

    #[test]
    fn approval_block_still_emits_lifecycle_message() {
        let change = JobStatusChange {
            job_id: "job-1".to_string(),
            from: JobStatus::Running,
            to: JobStatus::Blocked,
            issue_id: Some("issue-1".to_string()),
            project_id: "project-1".to_string(),
            parent_job_id: None,
            parent_tool_use_id: None,
            blocked_reason: None,
            cause: ChangeCause::Derived,
        };

        assert!(change.emits_blocked_lifecycle_message());
    }

    #[test]
    fn user_policy_is_confirm_gate() {
        let node = agent_node(None);
        assert_eq!(
            gate_for(Some(&node), Some(ConfirmPolicy::User)),
            CheckpointGate::ConfirmGate
        );
    }

    #[test]
    fn auto_policy_is_no_gate() {
        let node = agent_node(None);
        assert_eq!(
            gate_for(Some(&node), Some(ConfirmPolicy::Auto)),
            CheckpointGate::None
        );
    }

    #[test]
    fn checkpoint_node_is_command_gate() {
        let node = RecipeNode {
            id: "c".to_string(),
            node_type: RecipeNodeType::Checkpoint,
            name: "Check".to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: None,
            action_config: None,
            checkpoint_config: Some(crate::models::CheckpointNodeConfig {
                command: Some("bun run ci".to_string()),
                prompt: None,
            }),
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        };
        assert_eq!(gate_for(Some(&node), None), CheckpointGate::Command);
    }
}

#[cfg(test)]
mod turnless_settlement_tests {
    use super::*;

    #[tokio::test]
    async fn packet_calls_settle_atomically_only_after_work_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("calls.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','r','p','running',1,1,'{}');
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at)
               VALUES('parent','p','e','idle',1,1);",
        )
        .await
        .unwrap();
        for (index, runs, turn, artifact, caller_gone, expected) in [
            (
                0,
                vec!["crashed"],
                None,
                false,
                false,
                Some(JobStatus::Failed),
            ),
            (
                1,
                vec!["crashed"],
                None,
                true,
                false,
                Some(JobStatus::Complete),
            ),
            (
                2,
                vec!["exited"],
                None,
                false,
                false,
                Some(JobStatus::Failed),
            ),
            (3, vec![], None, false, false, None),
            (4, vec![], None, false, true, Some(JobStatus::Failed)),
            (10, vec![], None, true, true, Some(JobStatus::Failed)),
            (
                11,
                vec!["crashed"],
                None,
                false,
                false,
                Some(JobStatus::Failed),
            ),
            (5, vec!["live", "crashed"], None, true, true, None),
            (6, vec!["starting", "exited"], None, false, true, None),
            (
                8,
                vec!["crashed"],
                Some(("initial", "interrupted")),
                true,
                true,
                None,
            ),
            (
                9,
                vec!["live"],
                Some(("initial", "complete")),
                true,
                false,
                Some(JobStatus::Complete),
            ),
        ] {
            let job = format!("child-{index}");
            let packet_id = format!("packet-{index}");
            let packet: crate::models::DelegatedWorkPacket =
                serde_json::from_value(serde_json::json!({
                    "id": packet_id, "parentJobId": "parent", "origin": "task_tool",
                    "title": "Call", "agentConfigId": "Explore", "ownership": {"cwd": "/tmp"},
                    "outputContract": {"schemaType": "return"}, "status": "running",
                    "resultArtifactJobId": job, "createdAt": 1
                }))
                .unwrap();
            db.write(move |conn| {
                let job = job.clone();
                let packet = packet.clone();
                let runs = runs.clone();
                let expected = expected.clone();
                Box::pin(async move {
                    conn.execute("INSERT INTO jobs(id,project_id,execution_id,parent_job_id,status,created_at,updated_at)
                        VALUES(?1,'p','e','parent','running',1,1)", (job.as_str(),)).await?;
                    crate::delegated_packets::insert(conn, "e", &packet).await?;
                    for (n, status) in runs.iter().enumerate() {
                        conn.execute("INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES(?1,?2,?3,?4,1)",
                            params![format!("{job}-run-{n}"), job.as_str(), *status, n as i64]).await?;
                    }
                    if index == 11 {
                        conn.execute("UPDATE runs SET error_message='original cause' WHERE job_id=?1", (job.as_str(),)).await?;
                    }
                    if let Some((reason, state)) = turn {
                        conn.execute("INSERT INTO turns(id,job_id,state,start_reason,sequence,created_at,updated_at,session_id)
                            VALUES(?1,?2,?3,?4,1,1,1,?2)", params![format!("{job}-turn"), job.as_str(), state, reason]).await?;
                    }
                    if artifact {
                        conn.execute("INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,version,confirmed,created_at,updated_at)
                            VALUES(?1,?2,'return','return','{}',1,1,1,1)", params![format!("{job}-artifact"), job.as_str()]).await?;
                    }
                    assert_eq!(reduce_delegated_child_job_with_caller_gone_conn(conn, &job, caller_gone).await?, expected, "case {index}");
                    let stored = crate::delegated_packets::find_by_result_job(conn, "e", &job).await?.unwrap();
                    let expected_packet = match expected {
                        Some(JobStatus::Complete) => crate::models::DelegatedStatus::Completed,
                        Some(JobStatus::Failed) => crate::models::DelegatedStatus::Failed,
                        _ => crate::models::DelegatedStatus::Running,
                    };
                    assert_eq!(stored.status, expected_packet, "packet case {index}");
                    let mut rows = conn.query("SELECT status FROM jobs WHERE id=?1", (job.as_str(),)).await?;
                    let status = rows.next().await?.unwrap().text(0)?;
                    assert_eq!(status, expected.as_ref().map(ToString::to_string).unwrap_or_else(|| "running".into()), "job case {index}");
                    drop(rows);
                    if index == 0 || index == 11 {
                        let mut rows = conn.query("SELECT error_message FROM runs WHERE job_id=?1", (job.as_str(),)).await?;
                        assert_eq!(rows.next().await?.unwrap().text(0)?, if index == 11 { "original cause" } else { "never started a turn; its run crashed" });
                    }
                    assert_eq!(reduce_delegated_child_job_with_caller_gone_conn(conn, &job, caller_gone).await?, None, "replay case {index}");
                    Ok(())
                })
            }).await.unwrap();
        }
    }
}

#[cfg(test)]
mod turn_facts_tests {
    use super::*;
    use cairn_db::job_head::{WorkHead, WORK_HEAD_WALK_LIMIT};

    fn per_column_sql() -> String {
        format!(
            "SELECT
               (SELECT state FROM turns
                WHERE job_id = ?1 AND NOT {UNSERVED_LAUNCH}
                ORDER BY created_at DESC, sequence DESC LIMIT 1),
               (SELECT state FROM turns
                WHERE job_id = ?1 AND state IN ('complete', 'failed')
                ORDER BY created_at DESC, sequence DESC LIMIT 1),
               EXISTS (
                 SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id AND t.job_id=j.id
                 WHERE j.id=?1 AND t.state='yielded' AND t.yield_reason='provider_limit'
               ),
               (SELECT end_reason FROM turns
                WHERE job_id = ?1 AND NOT {UNSERVED_LAUNCH}
                ORDER BY created_at DESC, sequence DESC LIMIT 1),
               (SELECT COALESCE(ended_at, updated_at) FROM turns
                WHERE job_id = ?1 AND NOT {UNSERVED_LAUNCH}
                ORDER BY created_at DESC, sequence DESC LIMIT 1)"
        )
    }

    async fn expected_facts(
        conn: &cairn_db::storage::TrackedConnection,
        job: &str,
        head: Option<Option<&str>>,
    ) -> DbResult<TurnFacts> {
        let mut rows = conn.query(&per_column_sql(), (job,)).await?;
        let row = rows
            .next()
            .await?
            .expect("the old form always yields a row");
        let legacy_work = row.opt_text(0)?.map(|state| WorkHead {
            id: String::new(),
            state,
            end_reason: None,
            ended: None,
        });
        let legacy_work = match (legacy_work, row.opt_text(3)?, row.opt_i64(4)?) {
            (Some(work), end_reason, ended) => Some(WorkHead {
                end_reason,
                ended,
                ..work
            }),
            (None, _, _) => None,
        };
        let outcome = row.opt_text(1)?;
        let held = row.i64(2)? != 0;
        drop(rows);
        let work = match head {
            None => legacy_work,
            Some(None) => None,
            Some(Some(id)) => {
                let mut rows = conn
                    .query(
                        "SELECT state, end_reason, COALESCE(ended_at, updated_at) FROM turns WHERE id = ?1",
                        (id,),
                    )
                    .await?;
                let row = rows.next().await?.expect("the expected head exists");
                Some(WorkHead {
                    id: id.to_string(),
                    state: row.text(0)?,
                    end_reason: row.opt_text(1)?,
                    ended: row.opt_i64(2)?,
                })
            }
        };
        Ok(turn_facts_from(work, outcome, held, WatchdogCut::Released))
    }

    async fn facts_db() -> LocalDb {
        let dir = tempfile::tempdir().unwrap().keep();
        let db = LocalDb::open_migrated_for_test(dir.join("facts.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','r','p','running',1,1,'{}');",
        )
        .await
        .unwrap();
        db
    }

    async fn insert_job(conn: &cairn_db::storage::TrackedConnection, job: &str) -> DbResult<()> {
        conn.execute(
            "INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at)
             VALUES(?1,'p','e','running',1,1)",
            (job,),
        )
        .await?;
        Ok(())
    }

    type Turn = (
        &'static str,
        &'static str,
        &'static str,
        i64,
        i64,
        Option<&'static str>,
        Option<i64>,
        Option<&'static str>,
        Option<&'static str>,
    );

    enum Expect {
        Legacy,
        Head(Option<&'static str>),
        Error(&'static str),
    }

    #[tokio::test]
    async fn turn_facts_read_the_work_turn_from_the_jobs_own_pointer() {
        let db = facts_db().await;
        let cases: Vec<(&str, Option<&str>, Vec<Turn>, Expect)> = vec![
            ("no-turns", None, vec![], Expect::Legacy),
            (
                "single-complete",
                None,
                vec![(
                    "a",
                    "complete",
                    "initial",
                    1,
                    10,
                    Some("completed"),
                    Some(20),
                    None,
                    None,
                )],
                Expect::Legacy,
            ),
            (
                "refused-launch-after-work",
                None,
                vec![
                    (
                        "a",
                        "failed",
                        "initial",
                        1,
                        10,
                        Some("error"),
                        None,
                        None,
                        None,
                    ),
                    (
                        "b",
                        "cancelled",
                        "resume",
                        2,
                        40,
                        Some("launch_refused"),
                        Some(41),
                        None,
                        Some("a"),
                    ),
                ],
                Expect::Legacy,
            ),
            (
                "created-at-tie-broken-by-sequence",
                None,
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        1,
                        10,
                        Some("completed"),
                        Some(12),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "interrupted",
                        "resume",
                        2,
                        10,
                        Some("user_stop"),
                        None,
                        None,
                        Some("a"),
                    ),
                ],
                Expect::Legacy,
            ),
            (
                "outcome-older-than-latest",
                None,
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        1,
                        10,
                        Some("completed"),
                        Some(15),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "cancelled",
                        "resume",
                        2,
                        20,
                        Some("user_stop"),
                        Some(25),
                        None,
                        Some("a"),
                    ),
                    ("c", "pending", "resume", 3, 30, None, None, None, Some("b")),
                ],
                Expect::Legacy,
            ),
            (
                "provider-hold",
                Some("b"),
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        1,
                        10,
                        Some("completed"),
                        Some(15),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "yielded",
                        "resume",
                        2,
                        20,
                        None,
                        None,
                        Some("provider_limit"),
                        Some("a"),
                    ),
                    ("c", "running", "resume", 3, 30, None, None, None, Some("b")),
                ],
                Expect::Head(Some("b")),
            ),
            (
                "yield-not-provider",
                Some("a"),
                vec![(
                    "a",
                    "yielded",
                    "initial",
                    1,
                    10,
                    None,
                    None,
                    Some("ask_user"),
                    None,
                )],
                Expect::Head(Some("a")),
            ),
            (
                "tie-with-higher-old-sequence",
                Some("b"),
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        101,
                        10,
                        None,
                        Some(10),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "interrupted",
                        "correction_recovery",
                        1,
                        10,
                        Some("host_restart"),
                        Some(11),
                        None,
                        Some("a"),
                    ),
                ],
                Expect::Head(Some("b")),
            ),
            (
                "refused-head-steps-back",
                Some("c"),
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        9,
                        10,
                        None,
                        Some(10),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "interrupted",
                        "follow_up",
                        1,
                        10,
                        Some("host_restart"),
                        Some(11),
                        None,
                        Some("a"),
                    ),
                    (
                        "c",
                        "cancelled",
                        "follow_up",
                        2,
                        10,
                        Some("launch_refused"),
                        Some(12),
                        None,
                        Some("b"),
                    ),
                ],
                Expect::Head(Some("b")),
            ),
            (
                "only-refused",
                Some("a"),
                vec![(
                    "a",
                    "cancelled",
                    "initial",
                    1,
                    10,
                    Some("launch_refused"),
                    Some(10),
                    None,
                    None,
                )],
                Expect::Head(None),
            ),
            (
                "predecessor-cycle",
                Some("a"),
                vec![
                    (
                        "a",
                        "cancelled",
                        "follow_up",
                        1,
                        10,
                        Some("launch_refused"),
                        Some(10),
                        None,
                        Some("b"),
                    ),
                    (
                        "b",
                        "cancelled",
                        "follow_up",
                        2,
                        10,
                        Some("launch_refused"),
                        Some(10),
                        None,
                        Some("a"),
                    ),
                ],
                Expect::Error("cycle"),
            ),
        ];
        for (job, current, turns, expect) in cases {
            db.write(move |conn| {
                let turns = turns.clone();
                let expect = match &expect {
                    Expect::Legacy => Expect::Legacy,
                    Expect::Head(head) => Expect::Head(*head),
                    Expect::Error(text) => Expect::Error(text),
                };
                Box::pin(async move {
                    insert_job(conn, job).await?;
                    for (suffix, state, reason, sequence, created_at, end_reason, ended_at, yield_reason, _) in &turns {
                        conn.execute(
                            "INSERT INTO turns(id,job_id,state,start_reason,sequence,created_at,updated_at,
                               session_id,end_reason,ended_at,yield_reason)
                             VALUES(?1,?2,?3,?4,?5,?6,?6,?2,?7,?8,?9)",
                            params![
                                format!("{job}-{suffix}"),
                                job,
                                *state,
                                *reason,
                                *sequence,
                                *created_at,
                                *end_reason,
                                *ended_at,
                                *yield_reason
                            ],
                        )
                        .await?;
                    }
                    for (suffix, .., predecessor) in &turns {
                        if let Some(predecessor) = predecessor {
                            conn.execute(
                                "UPDATE turns SET predecessor_id = ?2 WHERE id = ?1",
                                (format!("{job}-{suffix}"), format!("{job}-{predecessor}")),
                            )
                            .await?;
                        }
                    }
                    if let Some(current) = current {
                        conn.execute(
                            "UPDATE jobs SET current_turn_id=?2 WHERE id=?1",
                            (job, format!("{job}-{current}")),
                        )
                        .await?;
                    }
                    let actual = turn_facts(conn, job).await;
                    match expect {
                        Expect::Error(text) => {
                            let error = actual.expect_err(job).to_string();
                            assert!(error.contains(text), "{job}: {error}");
                        }
                        expect => {
                            let head = match expect {
                                Expect::Head(head) => Some(head.map(|suffix| format!("{job}-{suffix}"))),
                                _ => None,
                            };
                            let expected = expected_facts(
                                conn,
                                job,
                                head.as_ref().map(|head| head.as_deref()),
                            )
                            .await?;
                            assert_eq!(
                                format!("{:?}", actual?),
                                format!("{expected:?}"),
                                "{job}"
                            );
                        }
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn a_claim_on_the_cut_turns_run_holds_it_whatever_turn_the_lease_names() {
        let db = facts_db().await;
        db.write(|conn| {
            Box::pin(async move {
                insert_job(conn, "cut").await?;
                conn.execute_batch(
                    "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                       VALUES('cut-session','cut','codex','open',1,1,1);
                     INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
                       VALUES('cut-run','cut','cut-session','live',1,1);
                     INSERT INTO turns(id,job_id,session_id,run_id,state,start_reason,end_reason,
                         sequence,created_at,updated_at,ended_at)
                       VALUES('cut-a','cut','cut-session','cut-run','interrupted','initial',
                         'watchdog_recovery',1,10,20,20);
                     UPDATE jobs SET current_turn_id='cut-a' WHERE id='cut';
                     INSERT INTO codex_watchdog_leases(run_id,session_id,provider_turn_id,generation,
                         runner_boot_id,phase,phase_deadline_at,last_provider_progress_at,
                         last_worker_heartbeat_at,armed_at,updated_at,state)
                       VALUES('cut-run','cut-session','provider-turn','g','boot',
                         'post_tool_continuation',15,10,10,10,30,'recovery_claimed');",
                )
                .await?;
                let held = turn_facts(conn, "cut").await?;
                assert!(held.awaiting_watchdog_recovery, "{held:?}");
                assert!(held.live(), "{held:?}");

                conn.execute(
                    "UPDATE codex_watchdog_leases SET state='terminalized' WHERE run_id='cut-run'",
                    (),
                )
                .await?;
                let released = turn_facts(conn, "cut").await?;
                assert!(!released.awaiting_watchdog_recovery, "{released:?}");
                assert!(released.latest_turn_settled(), "{released:?}");
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_broken_pointer_fails_visibly_and_an_overlong_refused_chain_recovers() {
        let db = facts_db().await;
        db.write(|conn| {
            Box::pin(async move {
                insert_job(conn, "owner").await?;
                insert_job(conn, "foreign").await?;
                insert_job(conn, "overlong").await?;
                conn.execute(
                    "INSERT INTO turns(id,job_id,state,start_reason,sequence,created_at,updated_at,session_id)
                     VALUES('owner-a','owner','complete','initial',1,10,10,'owner')",
                    (),
                )
                .await?;
                conn.execute("UPDATE jobs SET current_turn_id='owner-a' WHERE id='foreign'", ())
                    .await?;
                let error = turn_facts(conn, "foreign").await.expect_err("foreign").to_string();
                assert!(error.contains("another job"), "{error}");

                let mut predecessor: Option<String> = None;
                for link in 0..=WORK_HEAD_WALK_LIMIT {
                    if link == WORK_HEAD_WALK_LIMIT {
                        conn.execute(
                            "UPDATE jobs SET current_turn_id=?1 WHERE id='overlong'",
                            (predecessor.clone().unwrap(),),
                        )
                        .await?;
                        let facts = turn_facts(conn, "overlong").await?;
                        assert!(facts.work_state.is_none(), "{facts:?}");
                    }
                    let id = format!("overlong-{link}");
                    conn.execute(
                        "INSERT INTO turns(id,job_id,state,start_reason,end_reason,sequence,created_at,updated_at,
                           session_id,predecessor_id)
                         VALUES(?1,'overlong','cancelled','follow_up','launch_refused',?2,10,10,'overlong',?3)",
                        params![id.as_str(), link as i64, predecessor.as_deref()],
                    )
                    .await?;
                    predecessor = Some(id);
                }
                conn.execute(
                    "UPDATE jobs SET current_turn_id=?1 WHERE id='overlong'",
                    (predecessor.clone().unwrap(),),
                )
                .await?;
                let facts = turn_facts(conn, "overlong").await?;
                assert!(facts.work_state.is_none(), "{facts:?}");

                conn.execute(
                    "INSERT INTO turns(id,job_id,state,start_reason,sequence,created_at,updated_at,session_id)
                     VALUES('overlong-work','overlong','complete','initial',-1,9,9,'overlong')",
                    (),
                )
                .await?;
                conn.execute(
                    "UPDATE turns SET predecessor_id='overlong-work' WHERE id='overlong-0'",
                    (),
                )
                .await?;
                let facts = turn_facts(conn, "overlong").await?;
                assert_eq!(facts.work_state, Some(TurnState::Complete), "{facts:?}");
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}
