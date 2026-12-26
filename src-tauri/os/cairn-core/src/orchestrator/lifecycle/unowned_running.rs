use std::collections::HashSet;
use std::sync::Arc;

use cairn_attention::push::CHILD_UNOWNED_PUSH_PREFIX;

use crate::agent_process::process::AgentProcessState as ProcessState;
use crate::models::TurnEndReason;
use crate::orchestrator::attention_push::delete_pending_by_id;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};

use super::child_attention::{tell_child_watchers, wake_recipients, ChildFact};

#[doc(hidden)]
pub const UNOWNED_GRACE_SECS: i64 = 30;

pub(crate) const CONTINUATION_BUDGET: u32 = 3;

const OWED_MARGIN_SECS: i64 = 30;

#[doc(hidden)]
pub const UNOWNED_OWED_SECS: i64 =
    UNOWNED_GRACE_SECS + crate::orchestrator::PROCESS_SWEEP_INTERVAL_SECS as i64 + OWED_MARGIN_SECS;

#[doc(hidden)]
pub use crate::execution::jobs::liveness::Liveness;
use cairn_db::stored_status::notifications::{FailureOwner, OwedRecovery, RecoveryOwner};

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Episode {
    #[doc(hidden)]
    pub turn_id: String,
    #[doc(hidden)]
    pub state: String,
    #[doc(hidden)]
    pub end_reason: String,
    #[doc(hidden)]
    pub ended_at: i64,
    #[doc(hidden)]
    pub retries: u32,
    #[doc(hidden)]
    pub dispatch_failed: bool,
}

impl Episode {
    fn is_unfinished_failure(&self) -> bool {
        self.state == "interrupted"
            && (self.end_reason == TurnEndReason::ProviderFailure.to_string()
                || self.end_reason == TurnEndReason::Crash.to_string())
    }

    fn spent(&self) -> Option<Cause> {
        if self.dispatch_failed {
            Some(Cause::DispatchFailed)
        } else if self.retries >= CONTINUATION_BUDGET {
            Some(Cause::BudgetSpent)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Cause {
    BudgetSpent,
    DispatchFailed,
    LivenessUnknown { since: i64 },
}

impl Cause {
    pub(crate) fn tag(&self) -> &'static str {
        match self {
            Cause::BudgetSpent => "budget_spent",
            Cause::DispatchFailed => "dispatch_failed",
            Cause::LivenessUnknown { .. } => "liveness_unknown",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Decision {
    Leave,
    Report(Cause),
}

#[doc(hidden)]
pub fn decide(episode: &Episode, liveness: &Liveness, launch_claimed: bool, now: i64) -> Decision {
    if launch_claimed
        || !episode.is_unfinished_failure()
        || episode.ended_at > now - UNOWNED_GRACE_SECS
    {
        return Decision::Leave;
    }
    match liveness {
        Liveness::Alive { .. } | Liveness::Busy | Liveness::Dead => Decision::Leave,
        Liveness::Unknown { since } => Decision::Report(Cause::LivenessUnknown { since: *since }),
    }
}

pub(crate) async fn failure_owner_at_write(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
) -> cairn_core_base::storage::DbResult<FailureOwner> {
    let mut rows = conn
        .query(
            &format!("{CANDIDATE_SQL} AND j.id = (SELECT t.job_id FROM turns t WHERE t.id = ?1)"),
            cairn_db::turso::params![turn_id],
        )
        .await?;
    let job_id = match rows.next().await? {
        Some(row) => row.text(0)?,
        None => return Ok(FailureOwner::Operator),
    };
    drop(rows);
    let owed = episode_conn(conn, &job_id).await?.is_some_and(|episode| {
        episode.turn_id == turn_id && episode.is_unfinished_failure() && episode.spent().is_none()
    });
    Ok(if owed {
        FailureOwner::AutomaticRetry(OwedRecovery {
            by: RecoveryOwner::UnownedRunning,
            within_secs: UNOWNED_OWED_SECS,
        })
    } else {
        FailureOwner::Operator
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct UnownedJob {
    pub(crate) job_id: String,
    pub(crate) session_id: String,
    pub(crate) issue_id: String,
    pub(crate) issue_uri: String,
    pub(crate) child_node_uri: Option<String>,
    pub(crate) episode: Episode,
    #[doc(hidden)]
    pub decision: Decision,
}

impl UnownedJob {
    fn fingerprint(&self, cause: &Cause) -> String {
        format!("{}:{}", self.episode.turn_id, cause.tag())
    }

    pub(crate) fn render(&self, node_uri: &str, cause: &Cause, now: i64) -> String {
        let clock = crate::clock::host();
        let ended = clock.age(self.episode.ended_at, now);
        let why = match cause {
            Cause::BudgetSpent => format!(
                "Cairn continued it automatically on its warm process {} time{}, and each attempt \
                 ended the same way, so it will not try again on its own.",
                self.episode.retries,
                if self.episode.retries == 1 { "" } else { "s" }
            ),
            Cause::DispatchFailed => {
                "Cairn's automatic continuation on its warm process did not start.".to_string()
            }
            Cause::LivenessUnknown { since } => format!(
                "This host holds no process for it, yet its run still reads live (last updated \
                 {}). Whether its provider is alive is unknown, so Cairn has not launched a \
                 second one beside it.",
                clock.age(*since, now)
            ),
        };
        format!(
            "Child `{node_uri}` is marked running, but nothing is moving it, and {} is still \
             open.\n\nIts turn `{}` ended `{}` {ended} without finished work. {why}\n\nThe work \
             is resumable: send the node a message to continue it, or replace or close the \
             child.",
            self.issue_uri, self.episode.turn_id, self.episode.end_reason,
        )
    }
}

fn unowned_push_key(node_uri: &str) -> String {
    cairn_uri::canonicalize_uri_identity(&format!("{CHILD_UNOWNED_PUSH_PREFIX}:{node_uri}"))
}

#[doc(hidden)]
pub const CANDIDATE_SQL: &str = concat!(
    "SELECT j.id, j.current_session_id, i.id, p.key, i.number, e.seq,
            j.uri_segment, j.parent_job_id IS NULL
              AND (i.parent_issue_id IS NOT NULL OR i.parent_thread_id IS NOT NULL)
       FROM jobs j
       JOIN sessions s ON s.id = j.current_session_id AND s.status = 'open'
       JOIN executions e ON e.id = j.execution_id AND e.lifecycle = 'canonical'
       JOIN issues i ON i.id = j.issue_id AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ", 'failed')
       JOIN projects p ON p.id = i.project_id
      WHERE j.status = 'running'
        AND COALESCE(j.agent_config_id, '') != 'workflow'
        AND NOT EXISTS (
          SELECT 1 FROM turns live
           WHERE live.job_id = j.id AND ",
    cairn_db::live_turn_sql!("live"),
    "
        )
        AND NOT EXISTS (
          SELECT 1 FROM agent_waits w
           WHERE w.job_id = j.id AND w.state IN ('pending', 'resolving')
        )"
);

const EPISODE_SQL: &str = "SELECT t.id, t.state, COALESCE(t.end_reason, ''),
            COALESCE(t.ended_at, t.updated_at),
            EXISTS (
              SELECT 1 FROM turns s
               WHERE s.predecessor_id = t.id
                 AND s.start_reason = 'retry'
                 AND s.started_at IS NULL
                 AND s.state IN ('interrupted', 'cancelled')
                 AND COALESCE(s.end_reason, 'launch_refused') = 'launch_refused'
            )
       FROM turns t
      WHERE t.job_id = ?1
        AND COALESCE(t.end_reason, '') != 'launch_refused'
        AND NOT (t.start_reason = 'retry' AND t.started_at IS NULL
                 AND t.end_reason IS NULL AND t.state IN ('interrupted', 'cancelled'))
      ORDER BY t.created_at DESC, t.sequence DESC
      LIMIT 1";

async fn episode_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> cairn_core_base::storage::DbResult<Option<Episode>> {
    let mut rows = conn
        .query(EPISODE_SQL, cairn_db::turso::params![job_id])
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (turn_id, state, end_reason, ended_at, dispatch_failed) = (
        row.text(0)?,
        row.text(1)?,
        row.text(2)?,
        row.i64(3)?,
        row.i64(4)? != 0,
    );
    drop(rows);
    let retries = crate::execution::jobs::consecutive_retry_turn_count_conn(conn, &turn_id).await?;
    Ok(Some(Episode {
        turn_id,
        state,
        end_reason,
        ended_at,
        retries,
        dispatch_failed,
    }))
}

async fn episode(db: &LocalDb, job_id: &str) -> Result<Option<Episode>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move { episode_conn(conn, &job_id).await })
    })
    .await
    .map_err(|error| format!("unowned-running sweep failed to load a turn: {error}"))
}

#[doc(hidden)]
pub async fn unowned_jobs(
    processes: &ProcessState,
    db: &LocalDb,
    claimed: &HashSet<String>,
    now: i64,
) -> Result<Vec<UnownedJob>, String> {
    let candidates = db
        .query_all(CANDIDATE_SQL, (), |row| {
            let project_key = row.text(3)?;
            let number = row.i64(4)? as i32;
            let exec_seq = row.i64(5)? as i32;
            let segment = row.opt_text(6)?;
            let child = row.i64(7)? != 0;
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.text(2)?,
                cairn_uri::build_issue_uri(&project_key, number),
                segment.filter(|_| child).map(|segment| {
                    cairn_uri::build_node_uri(&project_key, number, exec_seq, &segment)
                }),
            ))
        })
        .await
        .map_err(|error| format!("unowned-running sweep failed to load candidates: {error}"))?;

    let mut unowned = Vec::new();
    for (job_id, session_id, issue_id, issue_uri, child_node_uri) in candidates {
        let Some(episode) = episode(db, &job_id).await? else {
            continue;
        };
        if !episode.is_unfinished_failure() {
            continue;
        }
        let liveness =
            crate::execution::jobs::liveness::read_liveness(processes, db, &job_id, &session_id)
                .await
                .map_err(|error| format!("unowned-running sweep: {error}"))?;
        let decision = decide(&episode, &liveness, claimed.contains(&job_id), now);
        if decision == Decision::Leave {
            continue;
        }
        unowned.push(UnownedJob {
            job_id,
            session_id,
            issue_id,
            issue_uri,
            child_node_uri,
            episode,
            decision,
        });
    }
    Ok(unowned)
}

async fn tell(db: &LocalDb, job: &UnownedJob, cause: &Cause) -> Result<Vec<String>, String> {
    let Some(node_uri) = job.child_node_uri.as_deref() else {
        return Ok(Vec::new());
    };
    tell_child_watchers(
        db,
        &ChildFact {
            issue_id: &job.issue_id,
            issue_uri: &job.issue_uri,
            node_uri,
            key: unowned_push_key(node_uri),
            fingerprint: job.fingerprint(cause),
            wake: cairn_attention::push::Wake::Wake,
        },
    )
    .await
}

fn hand_to_operator(db: &Arc<LocalDb>, job: &UnownedJob, cause: &Cause) -> Result<(), String> {
    let turn_id = job.episode.turn_id.clone();
    let tag = cause.tag();
    run_db_blocking({
        let db = db.clone();
        move || async move {
            db.write(|conn| {
                let turn_id = turn_id.clone();
                Box::pin(async move {
                    cairn_db::stored_status::notifications::failure_reported(conn, &turn_id, tag)
                        .await
                })
            })
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        }
    })
}

async fn withdraw_settled(db: &LocalDb, reported: &HashSet<String>) -> Result<usize, String> {
    let pending = db
        .query_all(
            "SELECT id, key FROM attention_pushes
              WHERE key LIKE ?1 AND delivered_event_id IS NULL AND retired_at IS NULL",
            (format!("{CHILD_UNOWNED_PUSH_PREFIX}:%"),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("unowned-running sweep failed to load its pushes: {error}"))?;
    let mut withdrawn = 0;
    for (id, key) in pending {
        if reported.contains(&key) {
            continue;
        }
        delete_pending_by_id(db, &id)
            .await
            .map_err(|error| format!("unowned-running sweep failed to withdraw {key}: {error}"))?;
        withdrawn += 1;
    }
    Ok(withdrawn)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct UnownedSweep {
    pub rederived: Vec<String>,
    #[doc(hidden)]
    pub reported: Vec<(String, Vec<String>)>,
    pub(crate) withdrawn: usize,
}

#[doc(hidden)]
pub fn sweep_unowned_running_in(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    now: i64,
) -> Result<UnownedSweep, String> {
    let mut held = orch.turn_end_tails.live_jobs();
    held.extend(orch.claimed_launch_job_ids());
    let rederived = rederive_running_with_nothing_behind(orch, db, now, &held)?;
    let found = run_db_blocking({
        let processes = orch.process_state.clone();
        let db = db.clone();
        let held = held.clone();
        move || async move { unowned_jobs(&processes, &db, &held, now).await }
    })?;
    let mut sweep = UnownedSweep {
        rederived,
        ..UnownedSweep::default()
    };
    let mut reported_keys = HashSet::new();
    for job in &found {
        match &job.decision {
            Decision::Leave => {}
            Decision::Report(cause) => {
                if let Some(node_uri) = job.child_node_uri.as_deref() {
                    reported_keys.insert(unowned_push_key(node_uri));
                }
                if let Err(error) = hand_to_operator(db, job, cause) {
                    log::warn!(
                        "unowned-running: job {}'s failure entry did not open: {error}",
                        &job.job_id[..job.job_id.len().min(8)]
                    );
                }
                let told = run_db_blocking({
                    let db = db.clone();
                    let job = job.clone();
                    let cause = cause.clone();
                    move || async move { tell(&db, &job, &cause).await }
                });
                match told {
                    Ok(recipients) if recipients.is_empty() => {}
                    Ok(recipients) => {
                        log::warn!(
                            "unowned-running: job {} is running with nothing moving it ({}), \
                             telling {} watcher(s)",
                            &job.job_id[..job.job_id.len().min(8)],
                            cause.tag(),
                            recipients.len()
                        );
                        wake_recipients(orch, &recipients, "unowned-running");
                        sweep.reported.push((job.job_id.clone(), recipients));
                    }
                    Err(error) => log::warn!(
                        "unowned-running notice for job {} failed: {error}",
                        &job.job_id[..job.job_id.len().min(8)]
                    ),
                }
            }
        }
    }
    sweep.withdrawn = run_db_blocking({
        let db = db.clone();
        move || async move { withdraw_settled(&db, &reported_keys).await }
    })?;
    if sweep.withdrawn > 0 {
        orch.notifier.emit_change("attention_pushes");
    }
    Ok(sweep)
}

fn rederive_running_with_nothing_behind(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    now: i64,
    held: &HashSet<String>,
) -> Result<Vec<String>, String> {
    let found = run_db_blocking({
        let db = db.clone();
        move || async move {
            crate::runs::queries::jobs_running_with_nothing_behind(&db, now - UNOWNED_GRACE_SECS)
                .await
        }
    })?;
    let found: Vec<_> = found
        .into_iter()
        .filter(|(job_id, _)| !held.contains(job_id))
        .collect();
    if found.is_empty() {
        return Ok(Vec::new());
    }
    let swept =
        crate::runs::queries::rederive_through_execution_sweeps(orch, found, &mut HashSet::new());
    let mut changed = Vec::new();
    for job_id in swept {
        let status = run_db_blocking({
            let db = db.clone();
            let job_id = job_id.clone();
            move || async move {
                db.query_opt_text("SELECT status FROM jobs WHERE id = ?1", (job_id,))
                    .await
                    .map_err(|error| error.to_string())
            }
        })?;
        if status.as_deref() != Some("running") {
            log::info!(
                "re-derived job {}: it read running with its head turn ended and nothing behind \
                 it, and now reads {}",
                &job_id[..job_id.len().min(8)],
                status.as_deref().unwrap_or("nothing")
            );
            changed.push(job_id);
        }
    }
    Ok(changed)
}

pub(crate) fn sweep_unowned_running(orch: &Orchestrator) -> UnownedSweep {
    let now = chrono::Utc::now().timestamp();
    match sweep_unowned_running_in(orch, &orch.db.local, now) {
        Ok(sweep) => sweep,
        Err(error) => {
            log::error!("unowned-running sweep failed: {error}");
            UnownedSweep::default()
        }
    }
}

pub(crate) async fn render_unowned_push_body(
    orch: &Orchestrator,
    recipient_job_id: &str,
    node_uri: &str,
) -> Option<String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, recipient_job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let now = chrono::Utc::now().timestamp();
    let standing = unowned_jobs(
        &orch.process_state,
        &db,
        &orch.claimed_launch_job_ids(),
        now,
    )
    .await
    .ok()?;
    let node_uri = cairn_uri::canonicalize_uri_identity(node_uri);
    let found = standing.into_iter().find_map(|job| {
        let Decision::Report(cause) = &job.decision else {
            return None;
        };
        let uri = job.child_node_uri.as_deref()?;
        (cairn_uri::canonicalize_uri_identity(uri) == node_uri).then(|| job.render(uri, cause, now))
    });
    Some(found.unwrap_or_else(|| {
        format!(
            "Child `{node_uri}` was reported as running with nothing moving it. It is no longer \
             in that state: it has started a turn, something is about to continue it, or its \
             issue has resolved. Nothing is owed here unless you want to check what it did."
        )
    }))
}
