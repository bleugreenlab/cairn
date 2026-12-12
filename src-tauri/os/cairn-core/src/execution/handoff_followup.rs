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
//!
//! ## Two halves of "wakes by itself"
//!
//! The predicate is the union of two different facts. What the job *awaits*
//! (a wait, a question, a permission, a started sub-task, a check request of
//! its own, an armed wake) is work outside its turn whose own settlement wakes
//! it, however long that takes. What Cairn *owes* it and has not carried yet (a
//! queued message, an owed result) is a delivery that should resume it now.
//! For a turn end both mean the same thing, so [`will_wake_by_itself`] reads
//! them together. They part ways once time has passed: an owed delivery still
//! uncarried long after it was due is a symptom, not a reason to wait.
//!
//! ## A yielded head nothing drives
//!
//! The same facts answer the converse question about a suspended job: a
//! self-suspended head turn must have something that will continue it. Either
//! the job still awaits something, a successor turn has started, a launch is
//! in flight, or the yield is under a recorded intentional disposition (an
//! active hold, an operator stop or park, a terminal job). A head that has
//! none of these [`STRANDED_YIELD_SECS`] after the thing it waited on settled
//! is stranded: cairn/9072's batch permission was denied, its
//! `permission_response` successor was minted two seconds later, and that
//! successor sat pending for an hour and a half with its run still live.
//!
//! [`stranded_yielded_heads`] reads that shape, a pending successor that never
//! started counting the same as none, and [`sweep_stranded_yields`] records
//! each episode once as a `yielded_head_stranded` runner event naming the
//! predecessor and successor turns, so a metric can count them. It is
//! detection only: nothing here starts, wakes, or replays anything, because a
//! blanket continuation from this vantage could rerun work whose outcome is
//! unknown. A watchdog-cut turn (`interrupted`, cairn/9108) is not a yield and
//! never reaches it.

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

/// What job `?1` awaits: work outside its turn whose own settlement wakes it.
/// Each arm is a fact the node is waiting on, never a guess about whether it
/// is still working.
static AWAITED_ARMS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "(EXISTS (SELECT 1 FROM agent_waits WHERE job_id = ?1 AND state IN ('pending', 'resolving'))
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
                     AND state IN {open}))",
        pending_permission = cairn_db::pending_permission_sql!(),
        requested = crate::execution::checks::requests::REQUESTED_CADENCE,
        open = crate::execution::checks::requests::OPEN_STATES,
    )
});

/// What Cairn owes job `?1` and has not carried yet: delivery resumes it. An
/// owed-result notice counts while it is inside the horizon (`?2`, its
/// earliest `created_at`) the delivery path still carries it in.
static UNDELIVERED_ARMS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let owed = crate::messages::side_channel::OWED_RESULT_SOURCE_KINDS
        .map(|kind| format!("'{kind}'"))
        .join(", ");
    format!(
        "(EXISTS (SELECT 1 FROM queued_messages WHERE job_id = ?1 AND delivered_at IS NULL)
       OR EXISTS (SELECT 1 FROM suppressed_wakes WHERE job_id = ?1 AND delivered_at IS NULL
                   AND created_at > ?2 AND source_kind IN ({owed})))"
    )
});

/// Something durable that will wake the job by itself: either half.
static SELF_SUSPENDED_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "SELECT 1 WHERE {} OR {} LIMIT 1",
        AWAITED_ARMS.as_str(),
        UNDELIVERED_ARMS.as_str()
    )
});

static AWAITED_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| format!("SELECT 1 WHERE {} LIMIT 1", AWAITED_ARMS.as_str()));

static UNDELIVERED_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| format!("SELECT 1 WHERE {} LIMIT 1", UNDELIVERED_ARMS.as_str()));

fn notice_cutoff(now: i64) -> i64 {
    now - crate::orchestrator::wakes::NOTICE_DELIVERY_HORIZON_SECS
}

/// Whether something durable will wake job `job_id` by itself, so a turn that
/// ended without its handoff is not the end of the story.
pub(crate) async fn will_wake_by_itself(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    let cutoff = notice_cutoff(chrono::Utc::now().timestamp());
    if conn
        .query_first_row(SELF_SUSPENDED_SQL.as_str(), params![job_id, cutoff])
        .await?
        .is_some()
    {
        return Ok(true);
    }
    armed_wake_outstanding(conn, job_id).await
}

/// Whether job `job_id` awaits something whose settlement wakes it: the
/// awaited half of [`will_wake_by_itself`], with the armed wakes.
pub(crate) async fn awaits_something(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    if conn
        .query_first_row(AWAITED_SQL.as_str(), params![job_id])
        .await?
        .is_some()
    {
        return Ok(true);
    }
    armed_wake_outstanding(conn, job_id).await
}

/// Whether Cairn owes job `job_id` a delivery it has not carried yet: the
/// undelivered half of [`will_wake_by_itself`].
async fn owes_delivery(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
    now: i64,
) -> DbResult<bool> {
    Ok(conn
        .query_first_row(
            UNDELIVERED_SQL.as_str(),
            params![job_id, notice_cutoff(now)],
        )
        .await?
        .is_some())
}

/// How long a self-suspended head may stand with nothing driving it, counted
/// from when the last thing it waited on settled, before it reads stranded.
/// Every owner that continues a yield (a wait's resolver, an answered
/// permission's successor driver, the idle flush, a hold's release) acts well
/// inside this; it is also the checkpoint the continuation-miss metric uses.
pub(crate) const STRANDED_YIELD_SECS: i64 = 600;

/// The runner event one stranded episode records, once per predecessor turn.
pub(crate) const STRANDED_YIELD_EVENT: &str = "yielded_head_stranded";

/// One self-suspended head turn that nothing is continuing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StrandedYield {
    pub(crate) job_id: String,
    /// The yielded turn: the job's head, or the predecessor of its head.
    pub(crate) predecessor_turn_id: String,
    pub(crate) yield_reason: String,
    pub(crate) run_id: Option<String>,
    pub(crate) run_status: Option<String>,
    pub(crate) run_exit_reason: Option<String>,
    /// The pending successor heading the job, minted and never started; `None`
    /// when no successor was minted at all.
    pub(crate) successor_turn_id: Option<String>,
    /// When the last thing the head waited on settled: the yield itself, the
    /// successor's minting, a permission answer, or a wait's resolution.
    pub(crate) owed_since: i64,
    /// A queued message or owed result stands undelivered beside it.
    pub(crate) undelivered: bool,
}

impl StrandedYield {
    /// The predecessor run's ending, which separates a continuation lost while
    /// its process lived (cairn/9072's shape) from one lost with its process.
    pub(crate) fn exit_class(&self) -> String {
        match (&self.run_status, &self.run_exit_reason) {
            (None, _) => "no_run".to_string(),
            (Some(_), Some(reason)) => format!("exited:{reason}"),
            (Some(status), None) => format!("run_{status}"),
        }
    }
}

/// Every non-terminal job whose head is a self-suspended turn, or a pending
/// successor of one, with no started successor, no running turn, no active
/// hold, and no operator stop or park on it. What it awaits and when it became
/// owed are judged per row afterwards.
static STRANDED_CANDIDATES_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let reasons = crate::messages::delivery::SELF_SUSPEND_REASONS
        .map(|reason| format!("'{reason}'"))
        .join(", ");
    format!(
        "SELECT j.id, p.id, p.yield_reason, p.run_id, r.status, r.exit_reason,
                CASE WHEN head.id <> p.id THEN head.id END,
                max(COALESCE(p.ended_at, p.updated_at),
                    CASE WHEN head.id <> p.id THEN head.created_at ELSE 0 END,
                    COALESCE((SELECT max(pr.responded_at) FROM permission_requests pr
                               WHERE pr.turn_id = p.id), 0),
                    COALESCE((SELECT max(w.resolved_at) FROM agent_waits w
                               WHERE w.predecessor_turn_id = p.id), 0) / 1000)
           FROM jobs j
           JOIN turns head ON head.id = j.current_turn_id
           JOIN turns p ON p.id = CASE head.state WHEN 'yielded' THEN head.id
                                                  WHEN 'pending' THEN head.predecessor_id END
           LEFT JOIN runs r ON r.id = p.run_id
          WHERE j.status NOT IN ('failed', 'cancelled', 'complete')
            AND p.job_id = j.id
            AND p.state = 'yielded'
            AND p.yield_reason IN ({reasons})
            AND COALESCE(p.end_reason, '') <> 'user_stop'
            AND COALESCE(r.exit_reason, '') <> 'user_stop'
            AND NOT EXISTS (SELECT 1 FROM turns s
                             WHERE s.predecessor_id = p.id AND s.started_at IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM turns live
                             WHERE live.job_id = j.id AND live.state = 'running')
            AND NOT EXISTS (SELECT 1 FROM provider_limit_holds h
                             WHERE h.job_id = j.id AND h.state = 'active')
            AND NOT EXISTS (SELECT 1 FROM task_parks tp
                             WHERE tp.job_id = j.id AND tp.turn_id IN (p.id, head.id))
          ORDER BY j.id"
    )
});

/// The self-suspended heads in `db` that nothing has continued for
/// [`STRANDED_YIELD_SECS`]. `claimed` is the set of jobs with a launch in
/// flight, held in memory, so it is passed in.
pub(crate) async fn stranded_yielded_heads(
    db: &crate::storage::LocalDb,
    claimed: &std::collections::HashSet<String>,
    now: i64,
) -> DbResult<Vec<StrandedYield>> {
    let claimed = claimed.clone();
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn.query(STRANDED_CANDIDATES_SQL.as_str(), ()).await?;
            let mut candidates = Vec::new();
            while let Some(row) = rows.next().await? {
                candidates.push(StrandedYield {
                    job_id: row.text(0)?,
                    predecessor_turn_id: row.text(1)?,
                    yield_reason: row.text(2)?,
                    run_id: row.opt_text(3)?,
                    run_status: row.opt_text(4)?,
                    run_exit_reason: row.opt_text(5)?,
                    successor_turn_id: row.opt_text(6)?,
                    owed_since: row.i64(7)?,
                    undelivered: false,
                });
            }
            drop(rows);
            let mut stranded = Vec::new();
            for mut candidate in candidates {
                if claimed.contains(&candidate.job_id)
                    || candidate.owed_since > now - STRANDED_YIELD_SECS
                    || awaits_something(conn, &candidate.job_id).await?
                {
                    continue;
                }
                candidate.undelivered = owes_delivery(conn, &candidate.job_id, now).await?;
                stranded.push(candidate);
            }
            Ok(stranded)
        })
    })
    .await
}

/// Record each stranded episode once, as a runner event keyed by its
/// predecessor turn, and return the ones recorded now.
pub(crate) async fn record_stranded_yields(
    db: &crate::storage::LocalDb,
    runner_incarnation: &str,
    stranded: Vec<StrandedYield>,
    now: i64,
) -> DbResult<Vec<StrandedYield>> {
    let mut recorded = Vec::new();
    for episode in stranded {
        let detail = serde_json::json!({
            "job_id": episode.job_id,
            "predecessor_turn_id": episode.predecessor_turn_id,
            "yield_reason": episode.yield_reason,
            "run_id": episode.run_id,
            "run_status": episode.run_status,
            "run_exit_reason": episode.run_exit_reason,
            "exit_class": episode.exit_class(),
            "successor_turn_id": episode.successor_turn_id,
            "owed_since": episode.owed_since,
            "stranded_for_s": now - episode.owed_since,
            "undelivered": episode.undelivered,
        });
        let saved = db
            .execute(
                "INSERT INTO runner_events(id, runner_incarnation, kind, occurred_at_ms, detail_json)
                 SELECT ?1, ?2, ?3, ?4, ?5
                  WHERE NOT EXISTS (
                    SELECT 1 FROM runner_events WHERE kind = ?3
                       AND json_extract(detail_json, '$.predecessor_turn_id') = ?6)",
                params![
                    uuid::Uuid::now_v7().to_string(),
                    runner_incarnation,
                    STRANDED_YIELD_EVENT,
                    now * 1000,
                    detail.to_string(),
                    episode.predecessor_turn_id.as_str()
                ],
            )
            .await?;
        if saved > 0 {
            recorded.push(episode);
        }
    }
    Ok(recorded)
}

/// The periodic pass: this host's private database, after this process's
/// restart resume has had its chance, the same scope and gate as the other
/// stranded-work sweeps. Observation only.
pub(crate) async fn sweep_stranded_yields(orch: &Orchestrator) -> usize {
    if !orch.restart_resume_boot_pass_over() {
        return 0;
    }
    let now = chrono::Utc::now().timestamp();
    let db = &orch.db.local;
    let stranded = match stranded_yielded_heads(db, &orch.claimed_launch_job_ids(), now).await {
        Ok(stranded) => stranded,
        Err(error) => {
            log::error!("stranded-yield sweep failed to read heads: {error}");
            return 0;
        }
    };
    if stranded.is_empty() {
        return 0;
    }
    let incarnation = orch.fleet.runner_incarnation().unwrap_or("embedded");
    let recorded = match record_stranded_yields(db, incarnation, stranded, now).await {
        Ok(recorded) => recorded,
        Err(error) => {
            log::error!("stranded-yield sweep failed to record: {error}");
            return 0;
        }
    };
    for episode in &recorded {
        log::warn!(
            "yielded head stranded: job {} turn {} ({}) has had nothing driving it for {}s; \
             successor {}, run {} {}, undelivered {}",
            episode.job_id,
            episode.predecessor_turn_id,
            episode.yield_reason,
            now - episode.owed_since,
            episode.successor_turn_id.as_deref().unwrap_or("none"),
            episode.run_id.as_deref().unwrap_or("none"),
            episode.exit_class(),
            episode.undelivered,
        );
    }
    recorded.len()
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
