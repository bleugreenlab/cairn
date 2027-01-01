use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, RowExt};
use cairn_db::storage::QueryConn as _;
use cairn_db::turso::params;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingHandoff {
    NotOwed,
    Asked,
    Continued,
    AwaitingReply,
    Unhanded(UnhandedNode),
}

pub(crate) const RESTEER_CAP: i64 = 3;
pub(crate) const PROGRESS_RESTEER_CAP: i64 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnwrittenReason {
    Quiet,
    Cut,
    ProgressCap,
}

impl UnwrittenReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Quiet => "quiet",
            Self::Cut => "cut",
            Self::ProgressCap => "progress_cap",
        }
    }

    pub fn from_stored(value: Option<&str>) -> Self {
        match value {
            Some("cut") => Self::Cut,
            Some("progress_cap") => Self::ProgressCap,
            _ => Self::Quiet,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnhandedNode {
    pub(crate) issue_id: String,
    pub(crate) issue_uri: String,
    pub(crate) node_uri: String,
    pub(crate) turn_id: String,
    #[doc(hidden)]
    pub reason: UnwrittenReason,
}

pub fn settle_missing_handoff(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
) -> Result<MissingHandoff, String> {
    settle_with(orch, job_id, run_id, HeadSource::Branch)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn settle_missing_handoff_at_head(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
    head: Option<&str>,
) -> Result<MissingHandoff, String> {
    settle_with(
        orch,
        job_id,
        run_id,
        HeadSource::Given(head.map(str::to_string)),
    )
}

enum HeadSource {
    Branch,
    #[cfg(any(test, feature = "test-utils"))]
    Given(Option<String>),
}

fn settle_with(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
    head: HeadSource,
) -> Result<MissingHandoff, String> {
    let orch = orch.clone();
    let job_id = job_id.to_string();
    let run_id = run_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        let dbs = orch.db.clone();
        if trial_running(&dbs.local, &job_id).await? {
            return Ok(MissingHandoff::NotOwed);
        }
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        if run_request_open(&dbs.local, &db, &job_id).await? {
            return Ok(MissingHandoff::NotOwed);
        }
        let gated = cairn_db::storage::pr_submissions::job_is_gated(&db, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        let head = match head {
            #[cfg(any(test, feature = "test-utils"))]
            HeadSource::Given(head) => head,
            HeadSource::Branch if gated => {
                crate::execution::cache::resolve_job_logical_head(&orch, &job_id)
                    .await
                    .ok()
            }
            HeadSource::Branch if may_owe_handoff(&db, &job_id).await? => {
                branch_head(&orch, &run_id).await
            }
            HeadSource::Branch => None,
        };
        db.write(|conn| {
            let job_id = job_id.clone();
            let run_id = run_id.clone();
            let head = head.clone();
            Box::pin(
                async move { settle_conn(conn, &job_id, &run_id, head.as_deref(), gated).await },
            )
        })
        .await
        .map_err(|e| e.to_string())
    })
}

pub(crate) fn settle_from_sweep(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<MissingHandoff>, String> {
    let run_id = {
        let orch = orch.clone();
        let job_id = job_id.to_string();
        cairn_core_base::storage::run_db_blocking(move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
                .await
                .map_err(|e| e.to_string())?;
            db.query_opt_text(
                "SELECT run_id FROM turns WHERE job_id = ?1 AND run_id IS NOT NULL
                  ORDER BY created_at DESC, sequence DESC LIMIT 1",
                params![job_id],
            )
            .await
            .map_err(|e| e.to_string())
        })?
    };
    match run_id {
        Some(run_id) => settle_with(orch, job_id, &run_id, HeadSource::Branch).map(Some),
        None => Ok(None),
    }
}

pub(crate) async fn run_request_open(
    private: &cairn_core_base::storage::LocalDb,
    owning: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Result<bool, String> {
    let runs = private
        .query_all(
            "SELECT DISTINCT rr.run_id FROM request_requesters rr
               JOIN requests q ON q.id = rr.request_id
              WHERE rr.active = 1 AND q.state IN ('open', 'accepted', 'acting')",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    for run_id in runs {
        if owning
            .query_opt(
                "SELECT 1 FROM runs WHERE id = ?1 AND job_id = ?2",
                params![run_id, job_id.to_string()],
                |row| row.i64(0),
            )
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn may_owe_handoff(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Result<bool, String> {
    db.query_opt(
        "SELECT 1 FROM jobs j
          WHERE j.id = ?1 AND j.handoff_unwritten_at IS NULL
            AND j.parent_job_id IS NULL AND j.recipe_node_id IS NOT NULL
            AND j.branch IS NOT NULL
            AND (j.status = 'blocked'
                 OR (j.status = 'idle'
                     AND EXISTS (SELECT 1 FROM todos t
                                  WHERE t.job_id = j.id AND t.status <> 'completed')))",
        params![job_id.to_string()],
        |row| row.i64(0),
    )
    .await
    .map(|found| found.is_some())
    .map_err(|error| error.to_string())
}

async fn branch_head(orch: &Orchestrator, run_id: &str) -> Option<String> {
    match crate::runs::branch::resolve_current_for_run(orch, run_id).await {
        Ok(resolution) => Some(resolution.commit_id),
        Err(error) => {
            log::debug!("handoff follow-up: branch head of run {run_id} unreadable: {error}");
            None
        }
    }
}

pub(crate) async fn trial_running(
    private: &cairn_core_base::storage::LocalDb,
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

fn steer_idempotency_key(job_id: &str, episode: i64, nudge: i64) -> String {
    let mut key = format!("handoff-followup:{job_id}");
    if episode > 0 {
        key.push_str(&format!(":e{episode}"));
    }
    if nudge > 1 {
        key.push_str(&format!(":{nudge}"));
    }
    key
}

pub(crate) enum Owed {
    Artifact(Option<String>),
    Submission {
        head: String,
        submitted: Option<(String, i64)>,
    },
    OpenWork {
        name: String,
        written_at: i64,
        open: i64,
    },
}

impl Owed {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Artifact(_) => "artifact",
            Self::Submission { .. } => "submission",
            Self::OpenWork { .. } => "open_work",
        }
    }

    fn phrases(&self) -> (String, String, &'static str, String) {
        match self {
            Self::Artifact(name) => {
                let (named, call) = match name.as_deref() {
                    Some(name) => (
                        format!("your node's handoff artifact `{name}`"),
                        format!(
                            "`write` to `cairn:~/{name}` with mode `create` and the fields the \
                             Output artifact section of your instructions lists"
                        ),
                    ),
                    None => (
                        "your node's output artifact".to_string(),
                        "`write` to the artifact the Output artifact section of your \
                         instructions names, with mode `create`"
                            .to_string(),
                    ),
                };
                (
                    format!("writing {named}"),
                    format!("written {named}"),
                    "write",
                    call,
                )
            }
            Self::Submission { head, submitted } => {
                let current = match submitted {
                    Some((oid, generation)) => format!(
                        "the submitted head is `{}` (generation {generation})",
                        short_oid(oid)
                    ),
                    None => "nothing is submitted yet".to_string(),
                };
                (
                    format!(
                        "submitting your committed head `{}` for review ({current})",
                        short_oid(head)
                    ),
                    "submitted your committed head for review".to_string(),
                    "submit",
                    "`write` to `cairn:~/create-pr` (mode `create` before your PR exists, \
                     `patch` after), and Cairn submits the committed head once it is published"
                        .to_string(),
                )
            }
            Self::OpenWork { name, open, .. } => (
                format!(
                    "finishing the {} you opened after writing `{name}`",
                    todos(*open)
                ),
                format!(
                    "finished or closed the {} you opened after writing `{name}`",
                    todos(*open)
                ),
                "finish",
                format!(
                    "complete the work and `write` to `cairn:~/{name}` with mode `patch`, or mark \
                     the todos completed if the work is not needed"
                ),
            ),
        }
    }

    fn key(&self, job_id: &str, episode: i64, nudge: i64) -> String {
        let key = steer_idempotency_key(job_id, episode, nudge);
        match self {
            Self::Artifact(_) => key,
            Self::Submission { submitted, .. } => format!(
                "{key}:g{}",
                submitted.as_ref().map_or(0, |(_, generation)| *generation)
            ),
            Self::OpenWork { written_at, .. } => format!("{key}:w{written_at}"),
        }
    }
}

fn todos(n: i64) -> String {
    if n == 1 {
        "1 todo".to_string()
    } else {
        format!("{n} todos")
    }
}

fn short_oid(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

pub(crate) fn reminder_text(owed: &Owed) -> String {
    if let Owed::OpenWork {
        name,
        written_at,
        open,
    } = owed
    {
        let at = chrono::DateTime::from_timestamp(*written_at, 0).map_or_else(
            || written_at.to_string(),
            |at| at.format("%H:%M UTC").to_string(),
        );
        let (still, are) = if *open == 1 {
            ("1 todo you updated", "is")
        } else {
            ("todos you updated", "are")
        };
        let count = if *open == 1 {
            String::new()
        } else {
            format!("{open} ")
        };
        return format!(
            "You wrote `{name}` at {at}, and since then {count}{still} {are} still open. If that \
             work is done, finish it and patch the artifact (`write` to `cairn:~/{name}` with mode \
             `patch`). If it is not needed, mark the todos completed. End a turn early only to ask \
             (`cairn:~/questions`) or to wait (`waitFor`, `cairn:~/wakes`). If a later turn ends \
             with them still open, no new commits and nothing you are waiting on, your parent is \
             told."
        );
    }
    let (without, _, act, call) = owed.phrases();
    format!(
        "This turn ended without {without}, so nothing has been handed off. If the work \
         is done, {act} it now: {call}. If it is not, keep going until it is, and end a turn \
         early only to ask for something or to wait on something. Ask through \
         `cairn:~/questions`, and wait through `waitFor` or `cairn:~/wakes`, so Cairn knows you \
         are waiting and wakes you. A turn-end check wave wakes you only if it fails. If your \
         instructions say to stop here without a handoff, end the turn: your parent will be \
         told. If a later turn ends without it, with no new commits and nothing you are waiting \
         on, your parent is told this node is idle without handoff."
    )
}

pub(crate) fn continue_text(owed: &Owed, n: i64, cap: i64) -> String {
    let (_, not_done, _, _) = owed.phrases();
    let condition = if cap > RESTEER_CAP {
        " (while you have open todos)"
    } else {
        ""
    };
    format!(
        "You have committed since the last reminder but have not {not_done}. Keep going \
         until the handoff, and end a turn early only to ask (`cairn:~/questions`) or to wait \
         (`waitFor`, `cairn:~/wakes`). This is follow-up {n} of {cap}{condition} after the first \
         reminder; a turn that commits or is cut off uses one, and once they are used up the \
         next turn that ends without it tells your parent."
    )
}

pub(crate) fn cut_text(owed: &Owed, cuts: &cairn_db::job_head::CutTurns) -> String {
    let (_, not_done, act, call) = owed.phrases();
    format!(
        "{}, before you had {not_done}, so nothing has been handed off. Continue where you \
         left off, and {act} it when the work is done: {call}.",
        crate::messages::cut_turn::your_last_turn_was_cut(cuts)
    )
}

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
       OR EXISTS (SELECT 1 FROM run_batch_detached
                   WHERE job_id = ?1 AND state IN ('parked', 'running'))
       OR EXISTS (SELECT 1 FROM check_requests
                   WHERE requester_job_id = ?1 AND cadence = '{requested}'
                     AND state IN {open}))",
        pending_permission = cairn_db::pending_permission_sql!(),
        requested = crate::execution::checks::requests::REQUESTED_CADENCE,
        open = crate::execution::checks::requests::OPEN_STATES,
    )
});

static UNDELIVERED_ARMS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let owed = crate::messages::side_channel::OWED_RESULT_SOURCE_KINDS
        .map(|kind| format!("'{kind}'"))
        .join(", ");
    format!(
        "(EXISTS (SELECT 1 FROM queued_messages WHERE job_id = ?1 AND delivered_at IS NULL)
       OR EXISTS (SELECT 1 FROM suppressed_wakes WHERE job_id = ?1 AND delivered_at IS NULL
                   AND (created_at > ?2 OR replay_pending = 1) AND source_kind IN ({owed})))"
    )
});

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

pub(crate) async fn will_wake_by_itself(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    will_wake_by_itself_at(conn, job_id, chrono::Utc::now().timestamp()).await
}

pub(crate) async fn will_wake_by_itself_at(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    now: i64,
) -> DbResult<bool> {
    let cutoff = notice_cutoff(now);
    if conn
        .query_first_row(SELF_SUSPENDED_SQL.as_str(), params![job_id, cutoff])
        .await?
        .is_some()
    {
        return Ok(true);
    }
    awaited_beyond_its_rows(conn, job_id).await
}

async fn awaited_beyond_its_rows(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    Ok(armed_wake_outstanding(conn, job_id).await? || live_child_routed_here(conn, job_id).await?)
}

macro_rules! unresolved_with_live_execution_sql {
    ($issue:literal) => {
        concat!(
            "NOT EXISTS (SELECT 1 FROM issues resolved_issue
                         WHERE resolved_issue.id = ",
            $issue,
            ".id AND ",
            cairn_db::resolved_issue_sql!(),
            ")
        AND EXISTS (SELECT 1 FROM executions e
                     WHERE e.issue_id = ",
            $issue,
            ".id
                       AND ((e.lifecycle = 'canonical'
                             AND e.status IN ('running', 'paused', 'held'))
                            OR (e.lifecycle = 'pending' AND e.status = 'held')))"
        )
    };
}

#[doc(hidden)]
pub const LIVE_CHILD_CANDIDATES_SQL: &str = concat!(
    "SELECT child.id FROM jobs me
       CROSS JOIN issues child INDEXED BY idx_issues_parent_id ON child.parent_issue_id = me.issue_id
      WHERE me.id = ?1
        AND ",
    unresolved_with_live_execution_sql!("child"),
    "
      ORDER BY child.id"
);

#[doc(hidden)]
pub const LIVE_WATCHED_ISSUE_SQL: &str = concat!(
    "SELECT 1 FROM issues watched
      WHERE watched.id = ?1
        AND watched.id IS NOT (SELECT issue_id FROM jobs WHERE id = ?2)
        AND ",
    unresolved_with_live_execution_sql!("watched"),
);

pub(crate) async fn live_child_routed_here(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    use cairn_core_base::storage::RowExt;
    let mut rows = conn
        .query(LIVE_CHILD_CANDIDATES_SQL, params![job_id])
        .await?;
    let mut children = Vec::new();
    while let Some(row) = rows.next().await? {
        children.push(row.text(0)?);
    }
    drop(rows);
    for child in &children {
        if matches!(
            crate::orchestrator::wakes::gate_owner_for_child_conn(conn, child).await?,
            cairn_attention::wakes::GateOwner::Job(owner) if owner == job_id
        ) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) async fn awaits_something(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    if conn
        .query_first_row(AWAITED_SQL.as_str(), params![job_id])
        .await?
        .is_some()
    {
        return Ok(true);
    }
    awaited_beyond_its_rows(conn, job_id).await
}

async fn owes_delivery(
    conn: &cairn_core_base::storage::TrackedConnection,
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

#[doc(hidden)]
pub const STRANDED_YIELD_SECS: i64 = 600;

#[doc(hidden)]
pub const STRANDED_YIELD_EVENT: &str = "yielded_head_stranded";

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct StrandedYield {
    #[doc(hidden)]
    pub job_id: String,
    #[doc(hidden)]
    pub predecessor_turn_id: String,
    #[doc(hidden)]
    pub yield_reason: String,
    #[doc(hidden)]
    pub run_id: Option<String>,
    #[doc(hidden)]
    pub run_status: Option<String>,
    #[doc(hidden)]
    pub run_exit_reason: Option<String>,
    #[doc(hidden)]
    pub successor_turn_id: Option<String>,
    #[doc(hidden)]
    pub owed_since: i64,
    #[doc(hidden)]
    pub undelivered: bool,
}

impl StrandedYield {
    #[doc(hidden)]
    pub fn exit_class(&self) -> String {
        match (&self.run_status, &self.run_exit_reason) {
            (None, _) => "no_run".to_string(),
            (Some(_), Some(reason)) => format!("exited:{reason}"),
            (Some(status), None) => format!("run_{status}"),
        }
    }
}

const UNSETTLED_JOB_STATUSES: [&str; 5] = ["pending", "running", "blocked", "idle", "service"];

// WHY: Turso seeks the status index only for a positive list, and without
// CROSS JOIN it drives this join from a scan of every turn.
#[doc(hidden)]
pub static STRANDED_CANDIDATES_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let statuses = quoted(&UNSETTLED_JOB_STATUSES);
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
           CROSS JOIN turns head ON head.id = j.current_turn_id
           CROSS JOIN turns p ON p.id = CASE head.state WHEN 'yielded' THEN head.id
                                                  WHEN 'pending' THEN head.predecessor_id END
           LEFT JOIN runs r ON r.id = p.run_id
          WHERE j.status IN ({statuses})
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

#[doc(hidden)]
pub async fn stranded_yielded_heads(
    db: &cairn_core_base::storage::LocalDb,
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

#[doc(hidden)]
pub async fn record_stranded_yields(
    db: &cairn_core_base::storage::LocalDb,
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

const ARMED_WAKES_SQL: &str = "SELECT id, job_id, source_kind, source_ref, fact_kinds_json, state,
            mute_until_kind, mute_until_ref, created_by, created_at, updated_at,
            one_shot, match_phrase
       FROM wake_subscriptions
      WHERE job_id = ?1 AND state = 'active'
        AND (created_by = 'agent'
             OR (created_by = ?2 AND one_shot = 1 AND source_kind = 'condition'))";

pub(crate) fn quoted(states: &[&str]) -> String {
    states
        .iter()
        .map(|state| format!("'{state}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) static WAVE_IN_FLIGHT_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        format!(
            "SELECT 1 FROM jobs j
           JOIN turn_end_check_attempts a ON a.id = j.turn_end_check_attempt_id
          WHERE j.id = ?1 AND a.state IN ({})",
            quoted(cairn_db::stored_status::jobs::TURN_END_ATTEMPT_ACTIVE_STATES)
        )
    });

static REQUEST_OPEN_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "SELECT 1 FROM check_requests r JOIN projects p ON p.id = r.project_id
          WHERE p.key = ?1 AND (r.number = ?2 OR r.id = ?3) AND r.state IN ({})",
        quoted(cairn_db::stored_status::jobs::CHECK_REQUEST_OPEN_STATES)
    )
});

pub(crate) async fn armed_wake_outstanding(
    conn: &cairn_core_base::storage::TrackedConnection,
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

async fn trigger_can_fire(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    subscription: &crate::orchestrator::wakes::WakeSubscription,
) -> DbResult<bool> {
    use crate::orchestrator::wakes::{
        FACT_KIND_CHECKS_SETTLED, SOURCE_KIND_CONDITION, SOURCE_KIND_PROCESS,
    };
    use cairn_attention::wakes::rebuild::RebuildClause;
    use cairn_attention::wakes::SOURCE_KIND_ISSUE;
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
        return crate::execution::terminal_refs::terminal_is_live_conn(conn, reference).await;
    }
    if subscription.source_kind == SOURCE_KIND_ISSUE {
        return issue_can_fire(conn, job_id, subscription, reference).await;
    }
    if let Some(clause) = RebuildClause::from_subscription(subscription) {
        return rebuild_can_fire(conn, job_id, &clause).await;
    }
    Ok(false)
}

async fn issue_can_fire(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    subscription: &crate::orchestrator::wakes::WakeSubscription,
    reference: &str,
) -> DbResult<bool> {
    use cairn_attention::wakes::{
        issue_watch_stood_down_conn, subscription_accepts_fact, SUBSCRIBER_WAKING_ISSUE_FACT_KINDS,
    };
    let Some(cairn_uri::CairnResource::Issue { project, number }) = cairn_uri::parse_uri(reference)
    else {
        return Ok(false);
    };
    // WHY: dispatch matches the stored reference by equality with the issue's canonical URI, so
    // any other spelling of the address never fires.
    let canonical =
        cairn_uri::canonicalize_uri_identity(&cairn_uri::build_issue_uri(&project, number));
    if canonical != reference {
        return Ok(false);
    }
    let Some(watched) = cairn_db::relations::resolve_issue_uri(conn, reference).await? else {
        return Ok(false);
    };
    if conn
        .query_first_row(
            LIVE_WATCHED_ISSUE_SQL,
            params![watched.issue_id.as_str(), job_id],
        )
        .await?
        .is_none()
    {
        return Ok(false);
    }
    for fact_kind in SUBSCRIBER_WAKING_ISSUE_FACT_KINDS {
        if subscription_accepts_fact(subscription, fact_kind)
            && !issue_watch_stood_down_conn(conn, job_id, reference, fact_kind).await?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn checks_unsettled(
    conn: &cairn_core_base::storage::TrackedConnection,
    uri: &str,
) -> DbResult<bool> {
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
    let Some(target) = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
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

async fn rebuild_can_fire(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    clause: &cairn_attention::wakes::rebuild::RebuildClause,
) -> DbResult<bool> {
    let cairn_attention::wakes::rebuild::RebuildTarget::Issue { project, number } = &clause.target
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
    followup_head: Option<String>,
    nudges: i64,
    episode: i64,
    unwritten: bool,
    issue_id: String,
    project_key: String,
    issue_number: i64,
    exec_seq: i64,
    segment: Option<String>,
}

async fn node_row(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<NodeRow>> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT j.status, j.execution_id, j.recipe_node_id, j.handoff_followup_turn_id,
                    j.handoff_unwritten_at IS NOT NULL, j.issue_id, p.key, i.number, e.seq,
                    j.uri_segment, j.handoff_followup_head, j.handoff_followup_nudges,
                    j.handoff_followup_episode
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
        followup_head: row.opt_text(10)?,
        nudges: row.i64(11)?,
        episode: row.i64(12)?,
    }))
}

enum Next {
    Steer(String),
    Mark(UnwrittenReason),
}

async fn queue_steer(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    run_id: &str,
    text: &str,
    key: &str,
) -> DbResult<()> {
    crate::messages::delivery::insert_system_direct_push_once_conn(
        conn,
        job_id,
        Some(run_id),
        text,
        DeliveryUrgency::Queue,
        key,
    )
    .await?;
    Ok(())
}

// WHY: A landing carries the branch to a head only it may submit. A batch member in `rebasing` is
// left out because its builder owes the repaired head, and a merged pull request counts only for the
// resolution it merged in, so a reopened issue owes its new commits.
const SUBMISSION_SETTLING_SQL: &str = "SELECT 1
     WHERE EXISTS (SELECT 1 FROM merge_requests
                    WHERE job_id = ?1 AND status = 'open' AND prose_hold_state IS NOT NULL)
        OR EXISTS (SELECT 1 FROM action_runs
                    WHERE parent_job_id = ?1 AND status IN ('pending', 'running'))
        OR EXISTS (SELECT 1 FROM merge_requests mr
                     JOIN merge_intents mi ON mi.merge_request_id = mr.id
                    WHERE mr.job_id = ?1 AND mr.status = 'open'
                      AND mi.state IN ('armed', 'landing'))
        OR EXISTS (SELECT 1 FROM merge_requests mr
                     JOIN batch_merge_members m ON m.merge_request_id = mr.id
                    WHERE mr.job_id = ?1 AND mr.status = 'open'
                      AND m.status IN ('batched', 'sealed'))
        OR EXISTS (SELECT 1 FROM merge_requests mr
                     JOIN issues i ON i.id = mr.issue_id
                    WHERE mr.job_id = ?1 AND mr.status = 'merged'
                      AND mr.issue_resolution_generation = i.resolution_generation)";

pub(crate) async fn submission_settling(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    Ok(
        cairn_core_base::merge_requests::landing_journal::job_is_landing(job_id)
            || conn
                .query_first_row(SUBMISSION_SETTLING_SQL, params![job_id])
                .await?
                .is_some()
            || crate::runs::branch::unsettled_merge_conn(conn, job_id)
                .await?
                .is_some(),
    )
}

async fn owed_handoff(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    node: &NodeRow,
    head: Option<&str>,
    gated: bool,
) -> DbResult<Option<Owed>> {
    if gated {
        let Some(head) = head else {
            return Ok(None);
        };
        let current = cairn_db::storage::pr_submissions::current_for_job_conn(conn, job_id).await?;
        if current
            .as_ref()
            .is_some_and(|current| current.head.head_oid == head)
            || submission_settling(conn, job_id).await?
        {
            return Ok(None);
        }
        return Ok(Some(Owed::Submission {
            head: head.to_string(),
            submitted: current.map(|current| (current.head.head_oid, current.head.generation)),
        }));
    }
    if node.status == "idle" {
        return open_work(conn, job_id).await;
    }
    if node.status != "blocked" {
        return Ok(None);
    }
    Ok(cairn_workflow::advancement::recompute::missing_output_conn(
        conn,
        job_id,
        &node.execution_id,
        &node.node_id,
    )
    .await?
    .map(|missing| Owed::Artifact(missing.output_name)))
}

async fn open_work(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<Owed>> {
    let Some(row) = conn
        .query_first_row(
            "SELECT a.output_name, a.created_at,
                    (SELECT count(*) FROM todos t
                      WHERE t.job_id = ?1 AND t.status <> 'completed'
                        AND t.updated_at > a.created_at)
               FROM artifacts a
              WHERE a.job_id = ?1 AND a.output_name IS NOT NULL
              ORDER BY a.created_at DESC, a.version DESC
              LIMIT 1",
            params![job_id],
        )
        .await?
    else {
        return Ok(None);
    };
    let open = row.i64(2)?;
    if open == 0 {
        return Ok(None);
    }
    Ok(Some(Owed::OpenWork {
        name: row.text(0)?,
        written_at: row.i64(1)?,
        open,
    }))
}

pub(crate) async fn owed_now(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    head: Option<&str>,
    gated: bool,
) -> DbResult<Option<Owed>> {
    let Some(node) = node_row(conn, job_id).await? else {
        return Ok(None);
    };
    owed_handoff(conn, job_id, &node, head, gated).await
}

#[doc(hidden)]
pub async fn artifact_written_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<()> {
    let artifact_is_the_handoff = conn
        .query_first_row(
            "SELECT 1 FROM jobs
              WHERE id = ?1 AND submission_gate = 0 AND parent_job_id IS NULL
                AND recipe_node_id IS NOT NULL",
            params![job_id],
        )
        .await?
        .is_some();
    if artifact_is_the_handoff {
        cairn_core_base::merge_requests::submission::end_episode_conn(conn, job_id, at).await?;
    }
    Ok(())
}

pub(crate) async fn restart_marked_episode_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<()> {
    let resumed = conn
        .execute(
            "UPDATE jobs SET handoff_followup_episode = handoff_followup_episode + 1,
                             handoff_followup_restarted_at = ?2
              WHERE id = ?1 AND handoff_unwritten_at IS NOT NULL",
            params![job_id, at],
        )
        .await?;
    if resumed > 0 {
        cairn_core_base::merge_requests::submission::end_episode_conn(conn, job_id, at).await?;
    }
    Ok(())
}

pub(crate) async fn restart_if_from_parent_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    sender_job_id: &str,
    at: i64,
) -> DbResult<()> {
    use cairn_attention::wakes::{stable_recipient_for_job_conn, GateOwner, StableRecipient};
    let Some(marked) = conn
        .query_first_row(
            "SELECT issue_id FROM jobs
              WHERE id = ?1 AND handoff_unwritten_at IS NOT NULL AND issue_id IS NOT NULL",
            params![job_id],
        )
        .await?
    else {
        return Ok(());
    };
    let issue_id = marked.text(0)?;
    let parent =
        match crate::orchestrator::wakes::gate_owner_for_child_conn(conn, &issue_id).await? {
            GateOwner::Thread(thread_id) => StableRecipient::Thread(thread_id),
            GateOwner::Job(owner) => stable_recipient_for_job_conn(conn, &owner).await?,
            GateOwner::Operator => return Ok(()),
        };
    if stable_recipient_for_job_conn(conn, sender_job_id).await? == parent {
        restart_marked_episode_conn(conn, job_id, at).await?;
    }
    Ok(())
}

async fn has_open_todos(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    Ok(conn
        .query_first_row(
            "SELECT 1 FROM todos WHERE job_id = ?1 AND status <> 'completed' LIMIT 1",
            params![job_id],
        )
        .await?
        .is_some())
}

pub(crate) async fn settle_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    run_id: &str,
    head: Option<&str>,
    gated: bool,
) -> DbResult<MissingHandoff> {
    let Some(node) = node_row(conn, job_id).await? else {
        return Ok(MissingHandoff::NotOwed);
    };
    if node.unwritten {
        return Ok(MissingHandoff::NotOwed);
    }
    let Some(owed) = owed_handoff(conn, job_id, &node, head, gated).await? else {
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

    let cut = if latest.truncated {
        cairn_db::job_head::cut_turns_at_head_conn(conn, job_id)
            .await?
            .filter(|cuts| cuts.head().turn_id == latest.id)
    } else {
        None
    };
    let now = chrono::Utc::now().timestamp();
    let asked_at = match node.followup_turn_id.as_deref() {
        None => {
            let claimed = conn
                .execute(
                    "UPDATE jobs SET handoff_followup_turn_id = ?1, handoff_followup_head = ?2,
                                     handoff_followup_nudges = 1, updated_at = ?3
                     WHERE id = ?4 AND handoff_followup_turn_id IS NULL",
                    params![latest.id.as_str(), head, now, job_id],
                )
                .await?;
            if claimed == 0 {
                return Ok(MissingHandoff::AwaitingReply);
            }
            let text = match &cut {
                Some(cuts) => cut_text(&owed, cuts),
                None => reminder_text(&owed),
            };
            queue_steer(
                conn,
                job_id,
                run_id,
                &text,
                &owed.key(job_id, node.episode, 1),
            )
            .await?;
            return Ok(MissingHandoff::Asked);
        }
        Some(asked_at) if asked_at == latest.id => return Ok(MissingHandoff::AwaitingReply),
        Some(asked_at) => asked_at,
    };
    let nudges = node.nudges.max(1);
    if !crate::execution::delegation::system_direct_seen_by(
        conn,
        job_id,
        &owed.key(job_id, node.episode, nudges),
        &latest,
    )
    .await?
    {
        return Ok(MissingHandoff::AwaitingReply);
    }
    let progressed = matches!(
        (head, node.followup_head.as_deref()),
        (Some(now), Some(then)) if now != then
    );
    let resteers = nudges - 1;
    let cap = if progressed && has_open_todos(conn, job_id).await? {
        PROGRESS_RESTEER_CAP
    } else {
        RESTEER_CAP
    };
    let next = match (&cut, progressed) {
        (Some(cuts), _) if resteers < cap => Next::Steer(cut_text(&owed, cuts)),
        (None, true) if resteers < cap => Next::Steer(continue_text(&owed, resteers + 1, cap)),
        (Some(_), _) => Next::Mark(UnwrittenReason::Cut),
        (None, true) => Next::Mark(UnwrittenReason::ProgressCap),
        (None, false) => Next::Mark(UnwrittenReason::Quiet),
    };
    match next {
        Next::Steer(text) => {
            let claimed = conn
                .execute(
                    "UPDATE jobs SET handoff_followup_turn_id = ?1, handoff_followup_head = ?2,
                                     handoff_followup_nudges = ?3, updated_at = ?4
                     WHERE id = ?5 AND handoff_followup_turn_id = ?6
                       AND handoff_followup_nudges = ?7",
                    params![
                        latest.id.as_str(),
                        head,
                        nudges + 1,
                        now,
                        job_id,
                        asked_at,
                        node.nudges
                    ],
                )
                .await?;
            if claimed == 0 {
                return Ok(MissingHandoff::AwaitingReply);
            }
            let key = owed.key(job_id, node.episode, nudges + 1);
            queue_steer(conn, job_id, run_id, &text, &key).await?;
            Ok(MissingHandoff::Continued)
        }
        Next::Mark(reason) => {
            let marked = conn
                .execute(
                    "UPDATE jobs SET handoff_unwritten_at = ?1, handoff_unwritten_reason = ?2,
                                     updated_at = ?1
                     WHERE id = ?3 AND handoff_unwritten_at IS NULL",
                    params![now, reason.as_str(), job_id],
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
                reason,
            }))
        }
    }
}

#[cfg(feature = "test-utils")]
pub async fn settle_conn_for_test(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    run_id: &str,
    head: Option<&str>,
    gated: bool,
) -> DbResult<MissingHandoff> {
    settle_conn(conn, job_id, run_id, head, gated).await
}
