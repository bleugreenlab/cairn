use crate::execution::handoff_followup::{
    publication_in_flight, quoted, will_wake_by_itself_at, WAVE_IN_FLIGHT_SQL,
};
use cairn_core_base::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::storage::QueryConn as _;
use cairn_db::turso::params;

pub(crate) const DEAD_AIR_SETTLE_SECS: i64 = 60;

#[doc(hidden)]
pub const ESCALATE_BASE_SECS: i64 = 2 * 60 * 60;

#[doc(hidden)]
pub const OPERATOR_AFTER_SECS: i64 = 8 * 60 * 60;

#[doc(hidden)]
pub const DEFER_MAX_SECS: i64 = 7 * 24 * 60 * 60;

pub(crate) const DEAD_AIR_EVENT: &str = "dead_air_rung";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PauseReason {
    OperatorStop,
    Submitted,
    WaveInFlight,
    SiblingRunning,
    Awaits,
    RunRequest,
    Deferred,
    Muted,
}

impl PauseReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::OperatorStop => "operator_stop",
            Self::Submitted => "submitted",
            Self::WaveInFlight => "wave_in_flight",
            Self::SiblingRunning => "sibling_running",
            Self::Awaits => "awaits",
            Self::RunRequest => "run_request",
            Self::Deferred => "deferred",
            Self::Muted => "muted",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Candidate {
    pub(crate) job_id: String,
    pub(crate) execution_id: String,
    pub(crate) issue_id: String,
    pub(crate) project_id: String,
    pub(crate) issue_uri: String,
    pub(crate) node_uri: String,
    pub(crate) gated: bool,
    pub(crate) marked_at: Option<i64>,
    pub(crate) anchor_at: Option<i64>,
    pub(crate) escalations: i64,
    pub(crate) operator_anchor: Option<i64>,
    pub(crate) deferred_until: Option<i64>,
    pub(crate) restarted_at: Option<i64>,
    pub(crate) episode: i64,
    pub(crate) seat_held: bool,
    pub(crate) latest_turn_id: String,
    pub(crate) latest_ended_at: i64,
    pub(crate) user_stopped: bool,
}

const CANDIDATES_SQL: &str = concat!(
    "SELECT j.id, j.execution_id, j.issue_id, j.project_id, p.key, i.number, e.seq,
            j.uri_segment, j.submission_gate, j.handoff_unwritten_at, j.dead_air_anchor_at,
            j.dead_air_escalations, j.dead_air_operator_anchor, j.dead_air_deferred_until,
            EXISTS (SELECT 1 FROM run_queue q
                     WHERE q.execution_id = j.execution_id AND q.seat_place > 0
                       AND q.parked_at IS NULL),
            j.handoff_followup_restarted_at, j.handoff_followup_episode
       FROM jobs j
       JOIN executions e ON e.id = j.execution_id
       JOIN issues i ON i.id = j.issue_id
       JOIN projects p ON p.id = i.project_id
      WHERE j.status IN ('idle', 'blocked') AND j.head_turn = 'idle'
        AND j.parent_job_id IS NULL AND j.recipe_node_id IS NOT NULL
        AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
      ORDER BY j.id"
);

pub(crate) async fn candidates(
    conn: &TrackedConnection,
    claimed: &std::collections::HashSet<String>,
    now: i64,
) -> DbResult<Vec<Candidate>> {
    let mut rows = conn.query(CANDIDATES_SQL, ()).await?;
    let mut found = Vec::new();
    while let Some(row) = rows.next().await? {
        let project_key = row.text(4)?;
        let number = row.i64(5)? as i32;
        let segment = row.opt_text(7)?;
        let issue_uri = cairn_uri::build_issue_uri(&project_key, number);
        let node_uri = match segment.as_deref() {
            Some(segment) => cairn_uri::build_job_base_uri(
                &project_key,
                number,
                row.opt_i64(6)?.unwrap_or(1) as i32,
                segment,
                None,
            ),
            None => issue_uri.clone(),
        };
        found.push(Candidate {
            job_id: row.text(0)?,
            execution_id: row.text(1)?,
            issue_id: row.text(2)?,
            project_id: row.text(3)?,
            issue_uri,
            node_uri,
            gated: row.i64(8)? != 0,
            marked_at: row.opt_i64(9)?,
            anchor_at: row.opt_i64(10)?,
            escalations: row.i64(11)?,
            operator_anchor: row.opt_i64(12)?,
            deferred_until: row.opt_i64(13)?,
            seat_held: row.i64(14)? != 0,
            restarted_at: row.opt_i64(15)?,
            episode: row.i64(16)?,
            latest_turn_id: String::new(),
            latest_ended_at: 0,
            user_stopped: false,
        });
    }
    drop(rows);
    let mut resting = Vec::new();
    for mut candidate in found {
        if claimed.contains(&candidate.job_id) {
            continue;
        }
        let Some(latest) =
            crate::execution::delegation::latest_work_turn(conn, &candidate.job_id).await?
        else {
            continue;
        };
        if !latest.ended_owing_output() && !latest.user_stopped {
            continue;
        }
        let ended_at = conn
            .query_first_row(
                "SELECT COALESCE(ended_at, updated_at) FROM turns WHERE id = ?1",
                params![latest.id.as_str()],
            )
            .await?
            .map(|row| row.i64(0))
            .transpose()?
            .unwrap_or(0);
        if ended_at > now - DEAD_AIR_SETTLE_SECS {
            continue;
        }
        candidate.latest_turn_id = latest.id;
        candidate.latest_ended_at = ended_at;
        candidate.user_stopped = latest.user_stopped;
        resting.push(candidate);
    }
    Ok(resting)
}

static SIBLING_RUNNING_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "SELECT 1 FROM jobs o
          WHERE o.execution_id = ?2 AND o.id <> ?1
            AND o.status NOT IN ('failed', 'cancelled', 'complete')
            AND (o.head_turn IN ('running', 'resume_owed')
                 OR o.turn_end_attempt_state IN ({}))
          LIMIT 1",
        quoted(cairn_db::stored_status::jobs::TURN_END_ATTEMPT_ACTIVE_STATES)
    )
});

pub(crate) async fn paused(
    conn: &TrackedConnection,
    candidate: &Candidate,
    head: Option<&str>,
    private_awaits: Option<PauseReason>,
    now: i64,
) -> DbResult<Option<PauseReason>> {
    let job_id = candidate.job_id.as_str();
    if candidate.user_stopped {
        return Ok(Some(PauseReason::OperatorStop));
    }
    if candidate.gated {
        let current = cairn_db::storage::pr_submissions::current_for_job_conn(conn, job_id).await?;
        let resting = match (current, head) {
            (Some(current), Some(head)) => current.head.head_oid == head,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if resting || publication_in_flight(conn, job_id).await? {
            return Ok(Some(PauseReason::Submitted));
        }
    }
    if conn
        .query_first_row(WAVE_IN_FLIGHT_SQL.as_str(), params![job_id])
        .await?
        .is_some()
    {
        return Ok(Some(PauseReason::WaveInFlight));
    }
    if conn
        .query_first_row(
            SIBLING_RUNNING_SQL.as_str(),
            params![job_id, candidate.execution_id.as_str()],
        )
        .await?
        .is_some()
    {
        return Ok(Some(PauseReason::SiblingRunning));
    }
    if will_wake_by_itself_at(conn, job_id, now).await? {
        return Ok(Some(PauseReason::Awaits));
    }
    if let Some(reason) = private_awaits {
        return Ok(Some(reason));
    }
    if candidate.deferred_until.is_some_and(|until| until > now) {
        return Ok(Some(PauseReason::Deferred));
    }
    if issue_muted(conn, candidate).await? {
        return Ok(Some(PauseReason::Muted));
    }
    Ok(None)
}

async fn issue_muted(conn: &TrackedConnection, candidate: &Candidate) -> DbResult<bool> {
    let issue_uri = cairn_uri::canonicalize_uri_identity(&candidate.issue_uri);
    let mut rows = conn
        .query(
            "SELECT DISTINCT w.job_id FROM wake_subscriptions w
               JOIN jobs h ON h.id = w.job_id
              WHERE w.state = 'muted' AND w.source_kind = 'issue' AND w.source_ref = ?1
                AND h.issue_id IS NOT ?2",
            params![issue_uri.as_str(), candidate.issue_id.as_str()],
        )
        .await?;
    let mut holders = Vec::new();
    while let Some(row) = rows.next().await? {
        holders.push(row.text(0)?);
    }
    drop(rows);
    for holder in holders {
        let wake = cairn_attention::wakes::mute_downgrade_conn(
            conn,
            &holder,
            "issue",
            Some(issue_uri.as_str()),
            cairn_attention::wakes::FACT_KIND_CHILD_UNHANDED,
            cairn_attention::push::Wake::Wake,
        )
        .await?;
        if wake != cairn_attention::push::Wake::Wake {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) async fn latest_parent_action(
    conn: &TrackedConnection,
    candidate: &Candidate,
) -> DbResult<i64> {
    Ok(conn
        .query_first_row(
            "SELECT COALESCE(max(rr.created_at), 0)
               FROM message_recipients rr
               JOIN messages m ON m.id = rr.message_id
               LEFT JOIN runs sr ON sr.id = m.sender_run_id
               LEFT JOIN jobs sj ON sj.id = sr.job_id
              WHERE rr.recipient_job_id = ?1 AND m.sender_name <> 'system'
                AND sj.issue_id IS NOT ?2",
            params![candidate.job_id.as_str(), candidate.issue_id.as_str()],
        )
        .await?
        .map(|row| row.i64(0))
        .transpose()?
        .unwrap_or(0))
}

pub(crate) fn fresh_anchor(candidate: &Candidate, parent_action_at: i64, now: i64) -> i64 {
    let lapsed_defer = candidate.deferred_until.filter(|until| *until <= now);
    [
        candidate.marked_at,
        Some(candidate.latest_ended_at),
        Some(parent_action_at),
        lapsed_defer,
    ]
    .into_iter()
    .flatten()
    .max()
    .unwrap_or(now)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct LadderStep {
    pub(crate) anchor: i64,
    pub(crate) reanchored: bool,
    pub(crate) escalate: Option<i64>,
    pub(crate) operator: bool,
}

pub(crate) fn escalation_due(anchor: i64, k: i64) -> i64 {
    anchor + ESCALATE_BASE_SECS * (1_i64 << k.clamp(0, 30))
}

pub(crate) fn ladder(candidate: &Candidate, fresh: i64, now: i64) -> LadderStep {
    let (anchor, reanchored, fired) = match candidate.anchor_at {
        Some(stored) if stored >= fresh => (stored, false, candidate.escalations),
        _ => (fresh, true, 0),
    };
    let mut step = LadderStep {
        anchor,
        reanchored,
        ..LadderStep::default()
    };
    if !candidate.seat_held {
        return step;
    }
    let mut due = None;
    let mut k = 0;
    while escalation_due(anchor, k) <= now && k < 31 {
        due = Some(k);
        k += 1;
    }
    step.escalate = due.filter(|k| *k >= fired);
    let told = candidate.operator_anchor == Some(anchor);
    step.operator = now >= anchor + OPERATOR_AFTER_SECS && !told;
    step
}

pub(crate) async fn claim_escalation(
    conn: &TrackedConnection,
    candidate: &Candidate,
    step: &LadderStep,
    k: i64,
) -> DbResult<bool> {
    let expected = if step.reanchored {
        None
    } else {
        Some(candidate.escalations)
    };
    Ok(conn
        .execute(
            "UPDATE jobs SET dead_air_anchor_at = ?2, dead_air_escalations = ?3
              WHERE id = ?1 AND dead_air_anchor_at IS ?4
                AND (?5 IS NULL OR dead_air_escalations = ?5)
                AND handoff_unwritten_at = ?6 AND handoff_followup_episode = ?7",
            params![
                candidate.job_id.as_str(),
                step.anchor,
                k + 1,
                candidate.anchor_at,
                expected,
                candidate.marked_at,
                candidate.episode
            ],
        )
        .await?
        > 0)
}

pub(crate) async fn reanchor(
    conn: &TrackedConnection,
    candidate: &Candidate,
    anchor: i64,
) -> DbResult<bool> {
    Ok(conn
        .execute(
            "UPDATE jobs SET dead_air_anchor_at = ?2, dead_air_escalations = 0
              WHERE id = ?1 AND dead_air_anchor_at IS ?3
                AND handoff_unwritten_at = ?4 AND handoff_followup_episode = ?5",
            params![
                candidate.job_id.as_str(),
                anchor,
                candidate.anchor_at,
                candidate.marked_at,
                candidate.episode
            ],
        )
        .await?
        > 0)
}

pub(crate) async fn claim_operator(
    conn: &TrackedConnection,
    candidate: &Candidate,
    anchor: i64,
    now: i64,
) -> DbResult<bool> {
    let claimed = conn
        .execute(
            "UPDATE jobs SET dead_air_operator_anchor = ?2
              WHERE id = ?1 AND dead_air_anchor_at = ?2
                AND dead_air_operator_anchor IS NOT ?2",
            params![candidate.job_id.as_str(), anchor],
        )
        .await?;
    if claimed == 0 {
        return Ok(false);
    }
    let source_id = format!("{}:{anchor}", candidate.job_id);
    let _ = cairn_db::stored_status::notifications::child_dead_air(
        conn,
        &cairn_db::stored_status::notifications::Cause {
            source_id: &source_id,
            project_id: &candidate.project_id,
            job_id: Some(&candidate.job_id),
            turn_id: None,
            issue_id: Some(&candidate.issue_id),
            at: anchor,
        },
        now - candidate.latest_ended_at,
    )
    .await?;
    Ok(true)
}

#[doc(hidden)]
pub async fn defer_conn(
    conn: &TrackedConnection,
    job_id: &str,
    until: i64,
    by: &str,
) -> DbResult<bool> {
    Ok(conn
        .execute(
            "UPDATE jobs SET dead_air_deferred_until = ?2, dead_air_deferred_by = ?3
              WHERE id = ?1",
            params![job_id, until, by],
        )
        .await?
        > 0)
}

pub fn parse_defer_until(until: &str, now: i64) -> Result<i64, String> {
    let until = until.trim();
    let at = if let Ok(at) = chrono::DateTime::parse_from_rfc3339(until) {
        at.timestamp()
    } else {
        let (digits, unit) = until.split_at(until.len().saturating_sub(1));
        let amount: i64 = digits.parse().map_err(|_| {
            format!(
                "until must be a duration such as `30m`, `4h` or `2d`, or an RFC 3339 time; got \
                 `{until}`"
            )
        })?;
        let unit = match unit {
            "m" => 60,
            "h" => 60 * 60,
            "d" => 24 * 60 * 60,
            _ => {
                return Err(format!(
                    "until's unit must be m, h or d (as in `4h`); got `{until}`"
                ))
            }
        };
        now + amount.max(0) * unit
    };
    if at <= now {
        return Err(format!("until must be in the future; `{until}` is not"));
    }
    Ok(at.min(now + DEFER_MAX_SECS))
}

pub async fn defer(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    until: &str,
    by: &str,
    writer_job: Option<&str>,
    dry_run: bool,
) -> Result<String, String> {
    let now = chrono::Utc::now().timestamp();
    let at = parse_defer_until(until, now)?;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let writer = match writer_job {
        Some(writer) => db
            .query_opt(
                "SELECT issue_id FROM jobs WHERE id = ?1",
                params![writer.to_string()],
                |row| row.opt_text(0),
            )
            .await
            .map_err(|error| error.to_string())?
            .flatten(),
        None => None,
    };
    let job = job_id.to_string();
    let issue = db
        .query_opt(
            "SELECT issue_id FROM jobs
              WHERE id = ?1 AND parent_job_id IS NULL AND recipe_node_id IS NOT NULL",
            params![job],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| {
            "defer applies to a recipe node; this address names no such node".to_string()
        })?;
    if writer.is_some() && writer == issue {
        return Err(
            "Refused: a node's dead-air clock is deferred by its parent, a coordinator, a \
             thread or the operator, not by anything on its own issue. Nothing was deferred."
                .to_string(),
        );
    }
    let when = chrono::DateTime::from_timestamp(at, 0)
        .map_or_else(|| at.to_string(), |at| at.to_rfc3339());
    if dry_run {
        return Ok(format!(
            "Would defer this node's idle reminders until {when}"
        ));
    }
    let (job, by) = (job_id.to_string(), by.to_string());
    db.write(move |conn| {
        let (job, by) = (job.clone(), by.clone());
        Box::pin(async move { defer_conn(conn, &job, at, &by).await })
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(format!(
        "Deferred this node's idle reminders until {when}. When the defer lapses the clock \
         restarts from then; mute its issue to silence it for good."
    ))
}
