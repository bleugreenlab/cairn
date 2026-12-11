//! The one steer a recipe agent node gets when a work turn ends without its
//! declared terminal artifact (cairn/8038).
//!
//! A recipe node's contract is its terminal artifact: `create-pr` for a
//! builder, `plan` for a planner. A completed work turn that leaves it
//! unwritten derives the node Blocked (`execution::missing_output`), and on its
//! own that parks the node until a person notices, while its last message may
//! claim the opposite. cairn/8028's builder said "I've written the PR artifact"
//! and had not; it sat for forty minutes until the operator asked.
//!
//! This seam is the node-level twin of the delegated task's missing-`return`
//! follow-up (`execution::delegation::runtime::return_followup`). The first
//! such turn end queues one system steer that states the fact and names the
//! call. A later work turn that saw the steer and still ended without the
//! artifact marks the node idle without handoff and tells its parent, and
//! nothing resumes the node automatically after that. The difference from the
//! task path is the second miss: a task fails so its waiting parent resumes,
//! but failing a recipe node would cascade through its execution, so the node
//! stays Blocked and resumable and the fact is surfaced instead.
//!
//! Both facts live on the job row (`handoff_followup_turn_id`,
//! `handoff_unwritten_at`) and the steer is written in the same transaction as
//! the first, so a restart or a replayed turn end can neither repeat the steer
//! nor surface a node that was never asked.
//!
//! ## Who owes one
//!
//! A top-level recipe node (`recipe_node_id` set, no `parent_job_id`) on an
//! unresolved issue whose status derives Blocked on a missing output, through
//! the same rule the sweep and the node summary read. Delegated tasks have
//! their own `return` follow-up, calls and workflows are one-shot and reaped,
//! and a thread has no output contract, so none of them reach this.
//!
//! ## Self-suspended work is left alone
//!
//! A turn that yielded (a `waitFor`, a held batch, a provider hold), failed, or
//! was stopped by the operator did not end its work and owes nothing. Neither
//! does a node that something durable will wake: an unanswered question or
//! permission request, a pending wait, an undelivered queued message, a result
//! Cairn owes it that no turn has carried yet (a detached batch's, or a
//! suspended call's whose turn had ended), or a sub-task that has started and
//! is still open. A sub-task that never started does not count: the standard
//! recipe mints the builder's review task `pending` at launch, and it waits on
//! the builder, not the other way round. The node summary and census read the
//! same predicate ([`will_wake_by_itself`]), so they never say "nothing resumes
//! it" about a node this leaves alone.
//!
//! A wake the agent armed itself through `cairn:~/wakes` counts while its
//! trigger can still fire, judged from the fact that fires it
//! ([`armed_wake_outstanding`]): a checks subscription while the watched node's
//! current turn-end wave is in flight (or, on one check request, while that
//! request is open), a terminal subscription while the terminal is live, a
//! rebuild subscription until it fires (it is deleted when it does). So does
//! the one-shot settle wake a checks wait that resolved `not_placed` hands the
//! node, the one system-created row of that shape. Nothing else counts. Every
//! node holds standing system-created `peer` and `user` rows, a muted row
//! wakes nobody, and a row whose trigger is spent is exactly the forty-minute
//! silence this module exists to break: its mere presence must not turn the
//! follow-up off. Kinds only a thread arms (schedules, condition SQL,
//! measures) never reach here.
//!
//! A check request the node filed itself (`write cairn:~/checks`) and that has
//! not reached a terminal state counts too: filing arms its requester the
//! one-shot settle wake above, and its outcome wakes the requester when it
//! settles whether or not anything waits on it
//! (`execution::checks::requests::delivery`). The predicate asks the request
//! row directly, so it holds even before the wake row is read. Only the
//! requested cadence does; the cadences' own requests report through their
//! cadence, and the handoff-cadence lanes are filed by writing the artifact
//! this module is about, so they never apply.
//!
//! A profile generation's agent that ended its turn while its draft's trial
//! (its verification) runs owes nothing either: the trial's settlement wakes
//! it with what to do next. That fact lives in the private database, so it is
//! asked before the owning database's predicate ([`trial_running`]).

use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use crate::storage::{DbResult, RowExt};
use cairn_db::storage::QueryConn as _;
use cairn_db::turso::params;

/// What a turn end did about a recipe node's missing terminal artifact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingHandoff {
    /// Nothing is owed, or nothing is owed yet: the node is not blocked on its
    /// output after a turn that ended its work, it is waiting on something of
    /// its own, or it was already surfaced.
    NotOwed,
    /// The steer was queued against the turn that just ended.
    Asked,
    /// The steer is out, and no work turn that saw it has ended yet. A replay
    /// of the turn end that sent it lands here too.
    AwaitingReply,
    /// A work turn that saw the steer also ended without the artifact. The node
    /// is now marked idle without handoff and its parent is owed the fact.
    Unhanded(UnhandedNode),
}

/// A node just marked idle without handoff, as its parent hears of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnhandedNode {
    pub(crate) issue_id: String,
    pub(crate) issue_uri: String,
    pub(crate) node_uri: String,
    /// The work turn that ended without the artifact after the steer. One
    /// episode is one turn, so this is the push's fingerprint.
    pub(crate) turn_id: String,
}

/// Settle a recipe node's turn end that may have left its terminal artifact
/// unwritten. Call after the turn end's recompute, which is what derives the
/// missing output Blocked, and before the idle flush, which delivers the steer
/// this may queue.
pub fn settle_missing_handoff(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
) -> Result<MissingHandoff, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    let run_id = run_id.to_string();
    crate::storage::run_db_blocking(move || async move {
        if trial_running(&dbs.local, &job_id).await? {
            return Ok(MissingHandoff::NotOwed);
        }
        let db = crate::execution::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.write(|conn| {
            let job_id = job_id.clone();
            let run_id = run_id.clone();
            Box::pin(async move { settle_conn(conn, &job_id, &run_id).await })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

/// Whether job `job_id`'s agent runs an open profile generation whose draft's
/// verification is still running: its settlement wakes the agent.
pub(crate) async fn trial_running(
    private: &crate::storage::LocalDb,
    job_id: &str,
) -> Result<bool, String> {
    private
        .query_opt(
            "SELECT 1 FROM inference_generations g
               JOIN inference_verifications v ON v.id = g.verification_id
              WHERE g.job_id = ?1 AND g.state = 'running' AND v.outcome = 'running'
              LIMIT 1",
            params![job_id],
            |row| row.i64(0),
        )
        .await
        .map(|found| found.is_some())
        .map_err(|error| error.to_string())
}

fn steer_idempotency_key(job_id: &str) -> String {
    format!("handoff-followup:{job_id}")
}

/// The steer. It states the fact first, because the node's own last message
/// may have claimed the opposite, then the exact call, then what happens if it
/// is ignored.
pub(crate) fn steer_text(artifact_name: Option<&str>) -> String {
    let (named, call) = match artifact_name {
        Some(name) => (
            format!("your node's handoff artifact `{name}`"),
            format!(
                "`write` to `cairn:~/{name}` with mode `create` and the fields the Output \
                 artifact section of your instructions lists"
            ),
        ),
        None => (
            "your node's output artifact".to_string(),
            "`write` to the artifact the Output artifact section of your instructions names, \
             with mode `create`"
                .to_string(),
        ),
    };
    format!(
        "This turn ended without writing {named}, so nothing has been handed off and no one \
         has your work to review. If the work is done, write it now: {call}. If the work is not \
         done, continue it and write the artifact when it is. This is the only reminder: if \
         another turn ends without it, this node is marked idle without handoff and its parent \
         is told."
    )
}

/// Something durable that will wake the job by itself. Each arm is a fact the
/// node is waiting on, never a guess about whether it is still working. An
/// owed-result notice counts while it is inside the horizon the delivery path
/// still carries it in.
static SELF_SUSPENDED_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let owed = crate::messages::side_channel::OWED_RESULT_SOURCE_KINDS
        .map(|kind| format!("'{kind}'"))
        .join(", ");
    format!(
        "SELECT 1 WHERE
       EXISTS (SELECT 1 FROM queued_messages WHERE job_id = ?1 AND delivered_at IS NULL)
       OR EXISTS (SELECT 1 FROM agent_waits WHERE job_id = ?1 AND state IN ('pending', 'resolving'))
       OR EXISTS (SELECT 1 FROM suppressed_wakes WHERE job_id = ?1 AND delivered_at IS NULL
                   AND created_at > ?2 AND source_kind IN ({owed}))
       OR EXISTS (SELECT 1 FROM prompts p JOIN runs r ON r.id = p.run_id
                   WHERE r.job_id = ?1 AND p.response IS NULL AND p.withdrawn_at IS NULL)
       OR EXISTS (SELECT 1 FROM permission_requests pr LEFT JOIN runs r ON r.id = pr.run_id
                   WHERE COALESCE(pr.job_id, r.job_id) = ?1 AND {pending_permission})
       OR EXISTS (SELECT 1 FROM jobs task
                   WHERE task.parent_job_id = ?1
                     AND task.status NOT IN ('failed', 'cancelled', 'complete')
                     AND EXISTS (SELECT 1 FROM turns t WHERE t.job_id = task.id))
       OR EXISTS (SELECT 1 FROM check_requests
                   WHERE requester_job_id = ?1 AND cadence = '{requested}'
                     AND state IN {open})
     LIMIT 1",
        pending_permission = cairn_db::pending_permission_sql!(),
        requested = crate::execution::checks::requests::REQUESTED_CADENCE,
        open = crate::execution::checks::requests::OPEN_STATES,
    )
});

/// Whether something durable will wake job `job_id` by itself, so a turn that
/// ended without its handoff is not the end of the story.
pub(crate) async fn will_wake_by_itself(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    let cutoff =
        chrono::Utc::now().timestamp() - crate::orchestrator::wakes::NOTICE_DELIVERY_HORIZON_SECS;
    if conn
        .query_first_row(SELF_SUSPENDED_SQL.as_str(), params![job_id, cutoff])
        .await?
        .is_some()
    {
        return Ok(true);
    }
    armed_wake_outstanding(conn, job_id).await
}

/// The unmuted wakes armed for job `job_id`: the ones its agent made, and the
/// one-shot condition wake a `not_placed` checks wait left it (`?2`, its
/// `created_by`). The standing system rows are neither. The `(job_id, state)`
/// index serves it.
const ARMED_WAKES_SQL: &str = "SELECT id, job_id, source_kind, source_ref, fact_kinds_json, state,
            mute_until_kind, mute_until_ref, created_by, created_at, updated_at,
            one_shot, match_phrase
       FROM wake_subscriptions
      WHERE job_id = ?1 AND state = 'active'
        AND (created_by = 'agent'
             OR (created_by = ?2 AND one_shot = 1 AND source_kind = 'condition'))";

fn quoted(states: &[&str]) -> String {
    states
        .iter()
        .map(|state| format!("'{state}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A node's current turn-end wave is still in flight: its lanes have not all
/// settled, so the settled-checks edge that fires a subscription on them is
/// still to come. The run queue's own reading of an active attempt.
static WAVE_IN_FLIGHT_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "SELECT 1 FROM jobs j
           JOIN turn_end_check_attempts a ON a.id = j.turn_end_check_attempt_id
          WHERE j.id = ?1 AND a.state IN ({})",
        quoted(cairn_db::stored_status::jobs::TURN_END_ATTEMPT_ACTIVE_STATES)
    )
});

/// A check request, by its number (`?2`) or its id (`?3`), has not settled,
/// so its settlement wake is still to come.
static REQUEST_OPEN_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "SELECT 1 FROM check_requests r JOIN projects p ON p.id = r.project_id
          WHERE p.key = ?1 AND (r.number = ?2 OR r.id = ?3) AND r.state IN ({})",
        quoted(cairn_db::stored_status::jobs::CHECK_REQUEST_OPEN_STATES)
    )
});

/// Whether a wake armed for job `job_id` is still owed: some active armed
/// subscription whose trigger can still fire.
pub(crate) async fn armed_wake_outstanding(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            ARMED_WAKES_SQL,
            params![
                job_id,
                crate::orchestrator::wakes::NOT_PLACED_SETTLE_WAKE_BY
            ],
        )
        .await?;
    let mut armed = Vec::new();
    while let Some(row) = rows.next().await? {
        armed.push(crate::orchestrator::wakes::subscription_from_row(&row)?);
    }
    drop(rows);
    for subscription in &armed {
        if trigger_can_fire(conn, job_id, subscription).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the fact that fires `subscription` is still to come.
async fn trigger_can_fire(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
    subscription: &crate::orchestrator::wakes::WakeSubscription,
) -> DbResult<bool> {
    use crate::orchestrator::wakes::{
        RebuildClause, FACT_KIND_CHECKS_SETTLED, SOURCE_KIND_CONDITION, SOURCE_KIND_PROCESS,
    };
    let Some(reference) = subscription.source_ref.as_deref() else {
        return Ok(false);
    };
    let fact_kinds = subscription.fact_kinds.as_deref().unwrap_or_default();
    if subscription.source_kind == SOURCE_KIND_CONDITION
        && matches!(fact_kinds, [kind] if kind == FACT_KIND_CHECKS_SETTLED)
    {
        return checks_unsettled(conn, reference).await;
    }
    if subscription.source_kind == SOURCE_KIND_PROCESS {
        return crate::mcp::handlers::terminal_ref::terminal_is_live_conn(conn, reference).await;
    }
    if let Some(clause) = RebuildClause::from_subscription(subscription) {
        return rebuild_can_fire(conn, job_id, &clause).await;
    }
    Ok(false)
}

/// Whether the checks at `uri` are still to settle: one check request that is
/// still open, or a node's `/checks` whose turn-end wave is in flight.
async fn checks_unsettled(conn: &crate::storage::TrackedConnection, uri: &str) -> DbResult<bool> {
    if let Some(cairn_uri::CairnResource::ProjectCheckRequest { project, id }) =
        cairn_uri::parse_uri(uri)
    {
        let number = id.parse::<i64>().ok();
        return Ok(conn
            .query_first_row(
                REQUEST_OPEN_SQL.as_str(),
                params![project.as_str(), number, id.as_str()],
            )
            .await?
            .is_some());
    }
    let Ok(coords) = crate::execution::checks_settlement::checks_coords(uri, None) else {
        return Ok(false);
    };
    let Some(target) = crate::jobs::queries::job_id_for_node_coordinate_conn(
        conn,
        &coords.project,
        coords.number,
        coords.exec_seq,
        &coords.node_id,
        coords.task_name.as_deref(),
    )
    .await?
    else {
        return Ok(false);
    };
    Ok(conn
        .query_first_row(WAVE_IN_FLIGHT_SQL.as_str(), params![target.as_str()])
        .await?
        .is_some())
}

/// A rebuild subscription still exists only until it fires. One waiting on an
/// issue can never fire if that issue was closed without merging, or if it is
/// the subscriber's own issue, whose merge waits on the very handoff missing.
async fn rebuild_can_fire(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
    clause: &crate::orchestrator::wakes::RebuildClause,
) -> DbResult<bool> {
    let crate::orchestrator::wakes::RebuildTarget::Issue { project, number } = &clause.target
    else {
        return Ok(true);
    };
    Ok(conn
        .query_first_row(
            "SELECT 1 FROM issues i JOIN projects p ON p.id = i.project_id
              WHERE lower(p.key) = lower(?1) AND i.number = ?2 AND i.status != 'closed'
                AND i.id IS NOT (SELECT issue_id FROM jobs WHERE id = ?3)",
            params![project.as_str(), i64::from(*number), job_id],
        )
        .await?
        .is_some())
}

struct NodeRow {
    status: String,
    execution_id: String,
    node_id: String,
    followup_turn_id: Option<String>,
    unwritten: bool,
    issue_id: String,
    project_key: String,
    issue_number: i64,
    exec_seq: i64,
    segment: Option<String>,
}

async fn node_row(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<NodeRow>> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT j.status, j.execution_id, j.recipe_node_id, j.handoff_followup_turn_id,
                    j.handoff_unwritten_at IS NOT NULL, j.issue_id, p.key, i.number, e.seq,
                    j.uri_segment
               FROM jobs j
               JOIN executions e ON e.id = j.execution_id
               JOIN issues i ON i.id = j.issue_id
               JOIN projects p ON p.id = i.project_id
              WHERE j.id = ?1
                AND j.parent_job_id IS NULL
                AND j.recipe_node_id IS NOT NULL
                AND i.status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(NodeRow {
        status: row.text(0)?,
        execution_id: row.text(1)?,
        node_id: row.text(2)?,
        followup_turn_id: row.opt_text(3)?,
        unwritten: row.i64(4)? != 0,
        issue_id: row.text(5)?,
        project_key: row.text(6)?,
        issue_number: row.i64(7)?,
        exec_seq: row.opt_i64(8)?.unwrap_or(1),
        segment: row.opt_text(9)?,
    }))
}

async fn settle_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
    run_id: &str,
) -> DbResult<MissingHandoff> {
    let Some(node) = node_row(conn, job_id).await? else {
        return Ok(MissingHandoff::NotOwed);
    };
    // Read the derivation's verdict rather than re-deriving the contract, so
    // this seam can never disagree with the job's status.
    if node.status != "blocked" || node.unwritten {
        return Ok(MissingHandoff::NotOwed);
    }
    let Some(missing) = cairn_workflow::advancement::recompute::missing_output_conn(
        conn,
        job_id,
        &node.execution_id,
        &node.node_id,
    )
    .await?
    else {
        return Ok(MissingHandoff::NotOwed);
    };
    let Some(latest) = crate::execution::delegation::latest_work_turn(conn, job_id).await? else {
        return Ok(MissingHandoff::NotOwed);
    };
    if !latest.ended_owing_output() {
        return Ok(MissingHandoff::NotOwed);
    }
    if will_wake_by_itself(conn, job_id).await? {
        return Ok(MissingHandoff::NotOwed);
    }

    let key = steer_idempotency_key(job_id);
    let now = chrono::Utc::now().timestamp();
    match node.followup_turn_id {
        None => {
            let claimed = conn
                .execute(
                    "UPDATE jobs SET handoff_followup_turn_id = ?1, updated_at = ?2
                     WHERE id = ?3 AND handoff_followup_turn_id IS NULL",
                    params![latest.id.as_str(), now, job_id],
                )
                .await?;
            if claimed == 0 {
                return Ok(MissingHandoff::AwaitingReply);
            }
            crate::messages::delivery::insert_system_direct_push_once_conn(
                conn,
                job_id,
                Some(run_id),
                &steer_text(missing.output_name.as_deref()),
                DeliveryUrgency::Queue,
                &key,
            )
            .await?;
            Ok(MissingHandoff::Asked)
        }
        Some(asked_at) if asked_at == latest.id => Ok(MissingHandoff::AwaitingReply),
        Some(_) => {
            if !crate::execution::delegation::system_direct_seen_by(conn, job_id, &key, &latest)
                .await?
            {
                return Ok(MissingHandoff::AwaitingReply);
            }
            let marked = conn
                .execute(
                    "UPDATE jobs SET handoff_unwritten_at = ?1, updated_at = ?1
                     WHERE id = ?2 AND handoff_unwritten_at IS NULL",
                    params![now, job_id],
                )
                .await?;
            if marked == 0 {
                return Ok(MissingHandoff::NotOwed);
            }
            let number = node.issue_number as i32;
            let node_uri = match node.segment.as_deref() {
                Some(segment) => cairn_uri::build_job_base_uri(
                    &node.project_key,
                    number,
                    node.exec_seq as i32,
                    segment,
                    None,
                ),
                None => cairn_uri::build_issue_uri(&node.project_key, number),
            };
            Ok(MissingHandoff::Unhanded(UnhandedNode {
                issue_id: node.issue_id,
                issue_uri: cairn_uri::build_issue_uri(&node.project_key, number),
                node_uri,
                turn_id: latest.id,
            }))
        }
    }
}
