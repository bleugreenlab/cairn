use crate::storage::{DbResult, TrackedConnection};
use crate::turso::params;

use super::StatusWritten;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Activity {
    Active,
    Wanting,
    Dormant,
}

impl Activity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Wanting => "wanting",
            Self::Dormant => "dormant",
        }
    }

    pub fn from_stored(value: &str) -> Self {
        match value {
            "active" => Self::Active,
            "wanting" => Self::Wanting,
            _ => Self::Dormant,
        }
    }

    fn rank(self) -> u8 {
        match self {
            Self::Dormant => 0,
            Self::Wanting => 1,
            Self::Active => 2,
        }
    }

    pub fn max(self, other: Self) -> Self {
        if other.rank() > self.rank() {
            other
        } else {
            self
        }
    }
}

macro_rules! turn_end_moving_sql {
    () => {
        "turn_end_attempt_state IN ('requested', 'claimed', 'runtime_started', 'deferred', 'submitted')"
    };
}

macro_rules! turn_moving_sql {
    () => {
        "(status IN ('pending', 'running') AND (head_turn IN ('running', 'resume_owed') \
             OR (status = 'running' AND current_turn_id IS NULL) \
             OR open_cairn_waits > 0 OR hold_standing = 'timer'))"
    };
}

macro_rules! queue_active_sql {
    () => {
        concat!(
            "(",
            turn_end_moving_sql!(),
            " OR open_check_requests > 0 OR ",
            turn_moving_sql!(),
            ")"
        )
    };
}

pub const QUEUE_ACTIVE_SQL: &str = queue_active_sql!();

// WHY: the predicate of idx_jobs_queue_activity, verbatim: Turso substitutes a
// partial index only when the query's terms imply it.
pub const QUEUE_LISTED_SQL: &str =
    concat!("(", queue_active_sql!(), " OR hold_standing = 'queue')");

pub const QUEUE_ACTIVITY_SQL: &str = concat!(
    "CASE WHEN ",
    queue_active_sql!(),
    " THEN 'active' WHEN hold_standing = 'queue' THEN 'wanting' ELSE 'dormant' END"
);

const ACTIVITY_BESIDE_CHECKS_SQL: &str = concat!(
    "CASE WHEN ",
    turn_end_moving_sql!(),
    " OR ",
    turn_moving_sql!(),
    " THEN 'active' WHEN hold_standing = 'queue' THEN 'wanting' ELSE 'dormant' END"
);

pub const PERSON_WAIT_KINDS: &[&str] = &["operator_request", "artifact_gate"];

pub const TURN_END_ATTEMPT_ACTIVE_STATES: &[&str] = &[
    "requested",
    "claimed",
    "runtime_started",
    "deferred",
    "submitted",
];

macro_rules! sidebar_live_sql {
    () => {
        "(open_questions > 0 OR open_permissions > 0 OR head_turn IN ('running', 'resume_owed') \
         OR turn_end_attempt_state IN ('requested', 'claimed', 'runtime_started', 'deferred', 'submitted'))"
    };
}

// WHY: the predicate of idx_jobs_sidebar_live, verbatim, with unqualified
// columns, so a read binds `jobs` without an alias.
pub const SIDEBAR_LIVE_SQL: &str = sidebar_live_sql!();

pub const SIDEBAR_ACTIVITY_RANK_SQL: &str =
    "CASE WHEN open_questions > 0 OR open_permissions > 0 THEN 2 \
     WHEN head_turn IN ('running', 'resume_owed') THEN 1 ELSE 0 END";

pub const SIDEBAR_CHECKS_RUNNING_SQL: &str = "CASE WHEN turn_end_attempt_state IN \
     ('requested', 'claimed', 'runtime_started', 'deferred', 'submitted') THEN 1 ELSE 0 END";

pub const CHECK_REQUEST_OPEN_STATES: &[&str] = &["accepted", "queued", "granted", "running"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadTurn {
    Running,
    ResumeOwed,
    Idle,
}

impl HeadTurn {
    pub fn of_state(state: &str) -> Self {
        if matches!(state, "pending" | "running") {
            Self::Running
        } else {
            Self::Idle
        }
    }

    pub fn of(
        state: &str,
        start_reason: &str,
        run_id: Option<&str>,
        end_reason: Option<&str>,
    ) -> Self {
        match Self::of_state(state) {
            Self::Idle
                if state == "complete"
                    && start_reason == "dependency_unblock"
                    && run_id.is_none()
                    && end_reason.is_none() =>
            {
                Self::ResumeOwed
            }
            other => other,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::ResumeOwed => "resume_owed",
            Self::Idle => "idle",
        }
    }
}

pub fn wait_counts(state: &str, kind: Option<&str>) -> bool {
    match state {
        "resolving" => true,
        "pending" => kind.is_some_and(|kind| !PERSON_WAIT_KINDS.contains(&kind)),
        _ => false,
    }
}

pub fn wait_delta(
    before: Option<(&str, Option<&str>)>,
    after: Option<(&str, Option<&str>)>,
) -> i64 {
    let counted = |wait: Option<(&str, Option<&str>)>| {
        i64::from(wait.is_some_and(|(state, kind)| wait_counts(state, kind)))
    };
    counted(after) - counted(before)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldStanding {
    None,
    Queue,
    Timer,
    Other,
}

impl HoldStanding {
    pub fn of_active(
        boundary_source: &str,
        retry_not_before: Option<i64>,
        resume_gate: Option<&str>,
    ) -> Self {
        if boundary_source == "queue" {
            Self::Queue
        } else if retry_not_before.is_some() && resume_gate.is_none() {
            Self::Timer
        } else {
            Self::Other
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Queue => "queue",
            Self::Timer => "timer",
            Self::Other => "other",
        }
    }
}

#[derive(Clone, Copy)]
struct Feeds {
    thread_status: bool,
    issue_status: bool,
}

const HEAD_TURN_FEEDS: Feeds = Feeds {
    thread_status: true,
    issue_status: true,
};

const TURN_END_ATTEMPT_FEEDS: Feeds = Feeds {
    thread_status: false,
    issue_status: true,
};

async fn update_announcing(
    conn: &TrackedConnection,
    sql: &str,
    params: impl crate::turso::IntoParams,
    feeds: Feeds,
) -> DbResult<StatusWritten> {
    use crate::storage::RowExt;
    let mut rows = conn.query(sql, params).await?;
    let mut moved = Vec::new();
    while let Some(row) = rows.next().await? {
        moved.push((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?));
    }
    drop(rows);
    for (project_id, thread_id, issue_id) in &moved {
        let Some(project_id) = project_id else {
            continue;
        };
        if feeds.thread_status && thread_id.is_some() {
            conn.announce_on_commit(super::projection::THREAD_STATUS, project_id);
        }
        if feeds.issue_status && issue_id.is_some() {
            conn.announce_on_commit(super::projection::ISSUE_STATUS, project_id);
        }
    }
    Ok(StatusWritten {
        changed: !moved.is_empty(),
    })
}

pub async fn set_head_turn(
    conn: &TrackedConnection,
    job_id: &str,
    head: HeadTurn,
    now: i64,
) -> DbResult<StatusWritten> {
    update_announcing(
        conn,
        "UPDATE jobs SET head_turn = ?2, activity_at = ?3 WHERE id = ?1 AND head_turn <> ?2
         RETURNING project_id, thread_id, issue_id",
        params![job_id, head.as_str(), now],
        HEAD_TURN_FEEDS,
    )
    .await
}

pub async fn set_head_turn_at(
    conn: &TrackedConnection,
    turn_id: &str,
    head: HeadTurn,
    now: i64,
) -> DbResult<StatusWritten> {
    update_announcing(
        conn,
        "UPDATE jobs SET head_turn = ?2, activity_at = ?3
          WHERE current_turn_id = ?1 AND head_turn <> ?2
         RETURNING project_id, thread_id, issue_id",
        params![turn_id, head.as_str(), now],
        HEAD_TURN_FEEDS,
    )
    .await
}

pub async fn set_no_turn_running(
    conn: &TrackedConnection,
    job_id: &str,
    now: i64,
) -> DbResult<StatusWritten> {
    update_announcing(
        conn,
        "UPDATE jobs SET head_turn = 'idle', activity_at = ?2
          WHERE id = ?1 AND head_turn = 'running'
         RETURNING project_id, thread_id, issue_id",
        params![job_id, now],
        HEAD_TURN_FEEDS,
    )
    .await
}

pub async fn set_turn_end_attempt_state(
    conn: &TrackedConnection,
    job_id: &str,
    state: Option<&str>,
) -> DbResult<StatusWritten> {
    update_announcing(
        conn,
        "UPDATE jobs SET turn_end_attempt_state = ?2
          WHERE id = ?1 AND turn_end_attempt_state IS NOT ?2
         RETURNING project_id, thread_id, issue_id",
        params![job_id, state],
        TURN_END_ATTEMPT_FEEDS,
    )
    .await
}

pub async fn set_turn_end_attempt_state_if_pointed(
    conn: &TrackedConnection,
    job_id: &str,
    attempt_id: &str,
    state: &str,
) -> DbResult<StatusWritten> {
    update_announcing(
        conn,
        "UPDATE jobs SET turn_end_attempt_state = ?3
          WHERE id = ?1 AND turn_end_check_attempt_id = ?2
            AND turn_end_attempt_state IS NOT ?3
         RETURNING project_id, thread_id, issue_id",
        params![job_id, attempt_id, state],
        TURN_END_ATTEMPT_FEEDS,
    )
    .await
}

pub async fn add_open_cairn_waits(
    conn: &TrackedConnection,
    job_id: &str,
    delta: i64,
) -> DbResult<StatusWritten> {
    if delta == 0 {
        return Ok(StatusWritten::default());
    }
    let rows = conn
        .execute(
            "UPDATE jobs SET open_cairn_waits = open_cairn_waits + ?2 WHERE id = ?1",
            params![job_id, delta],
        )
        .await?;
    Ok(StatusWritten::from_rows(rows))
}

pub async fn set_hold_standing(
    conn: &TrackedConnection,
    job_id: &str,
    standing: HoldStanding,
) -> DbResult<StatusWritten> {
    let rows = conn
        .execute(
            "UPDATE jobs SET hold_standing = ?2 WHERE id = ?1 AND hold_standing <> ?2",
            params![job_id, standing.as_str()],
        )
        .await?;
    Ok(StatusWritten::from_rows(rows))
}

pub async fn add_open_check_requests(
    conn: &TrackedConnection,
    job_id: &str,
    delta: i64,
) -> DbResult<StatusWritten> {
    if delta == 0 {
        return Ok(StatusWritten::default());
    }
    let rows = conn
        .execute(
            "UPDATE jobs SET open_check_requests = open_check_requests + ?2 WHERE id = ?1",
            params![job_id, delta],
        )
        .await?;
    Ok(StatusWritten::from_rows(rows))
}

pub async fn non_dormant_executions(
    conn: &TrackedConnection,
) -> DbResult<std::collections::HashMap<String, Activity>> {
    execution_activities(conn, QUEUE_ACTIVITY_SQL).await
}

pub async fn working_beside_checks(
    conn: &TrackedConnection,
) -> DbResult<std::collections::HashMap<String, Activity>> {
    let mut working = execution_activities(conn, ACTIVITY_BESIDE_CHECKS_SQL).await?;
    working.retain(|_, activity| *activity != Activity::Dormant);
    Ok(working)
}

// WHY: `hold_standing = 'other'` covers both ungated supply rechecks and
// operator-gated holds, so the hold rows tell them apart.
async fn execution_activities(
    conn: &TrackedConnection,
    activity_sql: &str,
) -> DbResult<std::collections::HashMap<String, Activity>> {
    use crate::storage::RowExt;
    let sql = format!(
        "SELECT execution_id, {activity_sql} FROM jobs INDEXED BY idx_jobs_queue_activity
          WHERE {QUEUE_LISTED_SQL} AND execution_id IS NOT NULL
         UNION ALL
         SELECT j.execution_id, 'active'
           FROM provider_limit_holds h INDEXED BY idx_provider_limit_holds_one_active
           CROSS JOIN jobs j ON j.id = h.job_id
          WHERE h.state = 'active' AND h.resume_gate IS NULL
            AND j.hold_standing = 'other' AND j.status IN ('pending', 'running')
            AND j.execution_id IS NOT NULL
         UNION ALL
         SELECT j.execution_id, 'active'
           FROM provider_limit_holds h INDEXED BY idx_provider_limit_holds_undriven_supply
           CROSS JOIN jobs j ON j.id=h.job_id AND j.current_turn_id=h.turn_id
          WHERE h.state='resolved' AND h.kind='resume'
            AND h.boundary_source IN ('supply_reset','recheck')
            AND j.hold_standing='none' AND j.status IN ('pending','running')
            AND j.execution_id IS NOT NULL"
    );
    let mut rows = conn.query(&sql, ()).await?;
    let mut out = std::collections::HashMap::<String, Activity>::new();
    while let Some(row) = rows.next().await? {
        let activity = Activity::from_stored(&row.text(1)?);
        let entry = out.entry(row.text(0)?).or_insert(Activity::Dormant);
        *entry = entry.max(activity);
    }
    Ok(out)
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn seed_from_sources_for_test(db: &crate::storage::LocalDb) -> DbResult<()> {
    let migration = crate::storage::TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "job_stored_status")
        .expect("the stored-status migration is registered");
    let sql = migration.sql();
    let backfill = &sql[sql
        .find("UPDATE jobs SET head_turn")
        .expect("the migration carries its backfill")..];
    db.execute_script(
        "UPDATE jobs SET head_turn = 'idle', activity_at = NULL, turn_end_attempt_state = NULL,
                         open_cairn_waits = 0, hold_standing = 'none', open_check_requests = 0;",
    )
    .await?;
    db.execute_script(backfill).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wait_on_a_person_never_counts_and_any_resolving_wait_does() {
        assert!(wait_counts("resolving", Some("operator_request")));
        assert!(wait_counts("pending", Some("checks")));
        assert!(!wait_counts("pending", Some("operator_request")));
        assert!(!wait_counts("pending", None));
        assert!(!wait_counts("resolved", Some("checks")));
        assert_eq!(wait_delta(None, Some(("pending", Some("checks")))), 1);
        assert_eq!(
            wait_delta(
                Some(("pending", Some("operator_request"))),
                Some(("resolving", Some("operator_request")))
            ),
            1
        );
        assert_eq!(
            wait_delta(Some(("resolving", None)), Some(("resolved", None))),
            -1
        );
        assert_eq!(
            wait_delta(
                Some(("cancelled", Some("checks"))),
                Some(("cancelled", Some("checks")))
            ),
            0
        );
    }

    #[test]
    fn a_queue_hold_wants_and_a_timed_ungated_hold_is_a_timer() {
        assert_eq!(
            HoldStanding::of_active("queue", Some(1), None),
            HoldStanding::Queue
        );
        assert_eq!(
            HoldStanding::of_active("supply_reset", Some(1), None),
            HoldStanding::Timer
        );
        assert_eq!(
            HoldStanding::of_active("supply_reset", Some(1), Some("launch_failed")),
            HoldStanding::Other
        );
        assert_eq!(
            HoldStanding::of_active("unknown", None, None),
            HoldStanding::Other
        );
    }

    #[test]
    fn the_queue_predicates_name_the_same_states_as_the_classifiers() {
        for state in TURN_END_ATTEMPT_ACTIVE_STATES {
            assert!(QUEUE_ACTIVE_SQL.contains(&format!("'{state}'")));
        }
        assert!(QUEUE_LISTED_SQL.starts_with("((turn_end_attempt_state IN"));
        assert!(QUEUE_ACTIVITY_SQL.ends_with("ELSE 'dormant' END"));
    }
}
