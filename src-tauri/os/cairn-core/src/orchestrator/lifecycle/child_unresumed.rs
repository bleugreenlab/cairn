use std::collections::HashSet;

use crate::models::TurnEndReason;
use crate::orchestrator::attention_push::delete_pending_by_id;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

use super::child_attention::{tell_child_watchers, wake_recipients, ChildFact};

use cairn_attention::push::CHILD_UNRESUMED_PUSH_PREFIX;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Episode {
    pub(crate) turn_id: String,
    pub(crate) end_reason: String,
    pub(crate) started: bool,
    pub(crate) created_at: i64,
    pub(crate) sequence: i64,
    pub(crate) ended_at: i64,
    pub(crate) run_id: Option<String>,
    pub(crate) cut: bool,
}

impl Episode {
    fn watchdog_cut(&self) -> bool {
        self.end_reason == TurnEndReason::WatchdogRecovery.to_string()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunEvidence {
    pub(crate) id: String,
    pub(crate) status: String,
    pub(crate) exit_reason: Option<String>,
    pub(crate) bound: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Refusals {
    pub(crate) count: i64,
    pub(crate) newest_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnresumedChild {
    pub(crate) issue_id: String,
    pub(crate) issue_uri: String,
    pub(crate) node_uri: String,
    pub(crate) episode: Episode,
    pub(crate) run: Option<RunEvidence>,
    pub(crate) refusals: Refusals,
    pub(crate) resume_hold: Option<(String, String)>,
    pub(crate) given_up_reason: String,
}

impl UnresumedChild {
    pub(crate) fn fingerprint(&self) -> String {
        match &self.resume_hold {
            Some((id, _)) => format!("{}:held:{id}", self.episode.turn_id),
            None => self.episode.turn_id.clone(),
        }
    }

    fn key(&self) -> String {
        unresumed_push_key(&self.node_uri)
    }

    pub(crate) fn render(&self, now: i64) -> String {
        if let Some((_, description)) = &self.resume_hold {
            return format!(
                "Child `{}` has unfinished work, and {} is still open. {} Its restart resume is held: {description}",
                self.node_uri, self.issue_uri, self.turn_sentence(now),
            );
        }
        let mut out = format!(
            "`{}` ({} still open): nothing is running its unfinished work. {} {}",
            self.node_uri,
            self.issue_uri,
            self.turn_sentence(now),
            self.resume_sentence(now),
        );
        if let Some(run) = &self.run {
            let subject = if run.bound {
                "Its run"
            } else {
                "The turn never had a run; the node's last run"
            };
            out.push_str(&format!(
                " {subject} `{}` reads `{}`{}.",
                run.id,
                run.status,
                run.exit_reason
                    .as_deref()
                    .map(|reason| format!(" (`{reason}`)"))
                    .unwrap_or_default(),
            ));
        }
        out.push_str(" Message it to continue it, or replace or close it.");
        out
    }

    fn turn_sentence(&self, now: i64) -> String {
        let episode = &self.episode;
        let ended = crate::clock::host().age(episode.ended_at, now);
        if episode.end_reason == TurnEndReason::Crash.to_string() {
            format!(
                "Its turn `{}` ended when its agent process died (`{}`, {ended}), so the \
                 outcome of its last tool call is unknown.",
                episode.turn_id, episode.end_reason
            )
        } else if episode.end_reason == TurnEndReason::ProviderFailure.to_string() {
            format!(
                "Its provider failed its turn `{}` (`{}`, {ended}).",
                episode.turn_id, episode.end_reason
            )
        } else if episode.watchdog_cut() {
            format!(
                "Its turn `{}` was cut off mid-flight by Cairn's provider watchdog (`{}`, \
                 {ended}), and a host restart ended the recovery that would have continued it.",
                episode.turn_id, episode.end_reason
            )
        } else if episode.started {
            format!(
                "Its turn `{}` was interrupted mid-flight by a host restart (`{}`, {ended}), so \
                 the outcome of its last tool call is unknown.",
                episode.turn_id, episode.end_reason
            )
        } else {
            format!(
                "Its queued turn `{}` was cancelled by a host restart before it started (`{}`, \
                 {ended}).",
                episode.turn_id, episode.end_reason
            )
        }
    }

    fn resume_sentence(&self, now: i64) -> String {
        let lead = format!(
            "Cairn's automatic resume of that turn gave up: {}",
            self.given_up_reason
        );
        match (self.refusals.count, self.refusals.newest_at) {
            (count, Some(newest_at)) if count > 0 => format!(
                "{lead} ({count} refused launch{} since; the newest {}).",
                if count == 1 { "" } else { "es" },
                crate::clock::host().age(newest_at, now),
            ),
            _ => format!("{lead}."),
        }
    }
}

fn unresumed_push_key(node_uri: &str) -> String {
    cairn_uri::canonicalize_uri_identity(&format!("{CHILD_UNRESUMED_PUSH_PREFIX}:{node_uri}"))
}

const CANDIDATE_SQL: &str = concat!(
    "SELECT j.id, j.status, i.id, p.key, i.number, e.seq, j.uri_segment
       FROM jobs j
       JOIN issues i ON i.id = j.issue_id
       JOIN projects p ON p.id = i.project_id
       JOIN executions e ON e.id = j.execution_id
      WHERE j.parent_job_id IS NULL
        AND j.uri_segment IS NOT NULL
        AND j.status NOT IN ('failed', 'cancelled', 'complete')
        AND e.lifecycle = 'canonical'
        AND (i.parent_issue_id IS NOT NULL OR i.parent_thread_id IS NOT NULL)
        AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ", 'failed')"
);

async fn episode_turn(db: &LocalDb, job_id: &str) -> Result<Option<Episode>, String> {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT t.id, COALESCE(t.end_reason, ''), t.started_at IS NOT NULL, t.created_at,
                    t.sequence, t.ended_at, t.run_id, {}
               FROM turns t
              WHERE t.job_id = ?1
                AND COALESCE(t.end_reason, '') != 'launch_refused'
              ORDER BY t.created_at DESC, t.sequence DESC
              LIMIT 1",
            crate::runs::queries::cut_turn_sql("t")
        )
    });
    let row = db
        .query_opt(SQL.as_str(), (job_id.to_string(),), |row| {
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.i64(2)? != 0,
                row.i64(3)?,
                row.i64(4)?,
                row.opt_i64(5)?,
                row.opt_text(6)?,
                row.i64(7)? != 0,
            ))
        })
        .await
        .map_err(|error| format!("unresumed-child sweep failed to load a turn: {error}"))?;
    let Some((turn_id, end_reason, started, created_at, sequence, ended_at, run_id, cut)) = row
    else {
        return Ok(None);
    };
    Ok(ended_at.map(|ended_at| Episode {
        turn_id,
        end_reason,
        started,
        created_at,
        sequence,
        ended_at,
        run_id,
        cut,
    }))
}

const IN_MOTION_SQL: &str = "SELECT 1 WHERE
       EXISTS (SELECT 1 FROM runs WHERE job_id = ?1 AND status IN ('starting', 'live'))
       OR EXISTS (SELECT 1 FROM queued_messages WHERE job_id = ?1 AND delivered_at IS NULL)
       OR EXISTS (SELECT 1 FROM agent_waits WHERE job_id = ?1 AND state IN ('pending', 'resolving'))
     LIMIT 1";

const OPEN_TASKS_SQL: &str = "SELECT task.id,
            COALESCE((SELECT head.ended_at IS NULL FROM turns head
                       WHERE head.job_id = task.id
                       ORDER BY head.created_at DESC, head.sequence DESC
                       LIMIT 1), 0)
       FROM jobs task
      WHERE task.parent_job_id = ?1
        AND task.status NOT IN ('failed', 'cancelled', 'complete')";

async fn job_in_motion(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    db.query_opt(IN_MOTION_SQL, (job_id.to_string(),), |_| Ok(()))
        .await
        .map(|row| row.is_some())
        .map_err(|error| format!("unresumed-child sweep failed to read job motion: {error}"))
}

async fn in_motion(db: &LocalDb, job_id: &str, claimed: &HashSet<String>) -> Result<bool, String> {
    if claimed.contains(job_id) || job_in_motion(db, job_id).await? {
        return Ok(true);
    }
    let mut parents = vec![job_id.to_string()];
    while let Some(parent) = parents.pop() {
        let tasks = db
            .query_all(OPEN_TASKS_SQL, (parent,), |row| {
                Ok((row.text(0)?, row.i64(1)? != 0))
            })
            .await
            .map_err(|error| format!("unresumed-child sweep failed to load sub-tasks: {error}"))?;
        for (task, head_unended) in tasks {
            if head_unended || claimed.contains(&task) || job_in_motion(db, &task).await? {
                return Ok(true);
            }
            parents.push(task);
        }
    }
    Ok(false)
}

async fn run_evidence(
    db: &LocalDb,
    job_id: &str,
    episode: &Episode,
) -> Result<Option<RunEvidence>, String> {
    let row = match episode.run_id.as_deref() {
        Some(run_id) => {
            db.query_opt(
                "SELECT id, COALESCE(status, 'unknown'), exit_reason FROM runs WHERE id = ?1",
                (run_id.to_string(),),
                |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
            )
            .await
        }
        None => {
            db.query_opt(
                "SELECT id, COALESCE(status, 'unknown'), exit_reason FROM runs
                  WHERE job_id = ?1
                  ORDER BY created_at DESC, rowid DESC
                  LIMIT 1",
                (job_id.to_string(),),
                |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
            )
            .await
        }
    }
    .map_err(|error| format!("unresumed-child sweep failed to load a run: {error}"))?;
    Ok(row.map(|(id, status, exit_reason)| RunEvidence {
        id,
        status,
        exit_reason,
        bound: episode.run_id.is_some(),
    }))
}

async fn refusals_since(db: &LocalDb, job_id: &str, episode: &Episode) -> Result<Refusals, String> {
    db.query_opt(
        "SELECT COUNT(*), MAX(created_at) FROM turns
          WHERE job_id = ?1
            AND end_reason = 'launch_refused'
            AND (created_at > ?2 OR (created_at = ?2 AND sequence > ?3))",
        (job_id.to_string(), episode.created_at, episode.sequence),
        |row| {
            Ok(Refusals {
                count: row.i64(0)?,
                newest_at: row.opt_i64(1)?,
            })
        },
    )
    .await
    .map(Option::unwrap_or_default)
    .map_err(|error| format!("unresumed-child sweep failed to count refusals: {error}"))
}

struct Candidate {
    job_id: String,
    job_status: String,
    issue_id: String,
    issue_uri: String,
    node_uri: String,
}

pub(crate) async fn unresumed_children(
    db: &LocalDb,
    claimed: &HashSet<String>,
) -> Result<Vec<UnresumedChild>, String> {
    let candidates = db
        .query_all(CANDIDATE_SQL, (), |row| {
            let project_key = row.text(3)?;
            let number = row.i64(4)? as i32;
            let exec_seq = row.i64(5)? as i32;
            let segment = row.text(6)?;
            Ok(Candidate {
                job_id: row.text(0)?,
                job_status: row.text(1)?,
                issue_id: row.text(2)?,
                issue_uri: cairn_uri::build_issue_uri(&project_key, number),
                node_uri: cairn_uri::build_node_uri(&project_key, number, exec_seq, &segment),
            })
        })
        .await
        .map_err(|error| format!("unresumed-child sweep failed to load candidates: {error}"))?;

    let mut unresumed = Vec::new();
    for candidate in candidates {
        if let Some(child) = evaluate(db, candidate, claimed).await? {
            unresumed.push(child);
        }
    }
    Ok(unresumed)
}

async fn evaluate(
    db: &LocalDb,
    candidate: Candidate,
    claimed: &HashSet<String>,
) -> Result<Option<UnresumedChild>, String> {
    if crate::orchestrator::wakes::job_is_terminal(&candidate.job_status) {
        return Ok(None);
    }
    let Some(episode) = episode_turn(db, &candidate.job_id).await? else {
        return Ok(None);
    };
    if !episode.cut {
        return Ok(None);
    }
    let Some(ledger) = crate::runs::queries::resume_ledger_if_ready(db, &episode.turn_id).await?
    else {
        log::debug!(
            "child notice deferred for cut {} pending packed ledger history",
            episode.turn_id
        );
        return Ok(None);
    };
    let given_up = ledger.given_up.filter(|given_up| !given_up.permanent);
    let resume_hold = crate::orchestrator::wakes::active_supply_hold(db, &candidate.job_id)
        .await?
        .filter(|hold| hold.kind == crate::orchestrator::wakes::HoldKind::Resume)
        .map(|hold| {
            let description = if let Some(gate) = hold.resume_gate.as_deref() {
                crate::messages::delivery::Hold::ProviderLimit {
                    retry_not_before: hold.retry_not_before,
                    gate: Some(
                        crate::messages::delivery::ProviderLimitGate::from_resume_gate(gate),
                    ),
                }
                .render()
            } else {
                crate::messages::delivery::Hold::no_supply(&hold)
                    .expect("a resume hold is a supply hold")
                    .render()
            };
            let latest_cause =
                serde_json::from_str::<Vec<serde_json::Value>>(&hold.launch_failures_json)
                    .ok()
                    .and_then(|failures| {
                        failures.last().and_then(|failure| {
                            failure
                                .get("cause")
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_owned)
                        })
                    });
            let description = match latest_cause {
                Some(cause) => format!("{description} Latest launch failure: {cause}"),
                None => description,
            };
            (hold.id, description)
        });
    if given_up.is_none() && resume_hold.is_none() {
        return Ok(None);
    }
    if in_motion(db, &candidate.job_id, claimed).await? {
        return Ok(None);
    }
    let run = run_evidence(db, &candidate.job_id, &episode).await?;
    let refusals = refusals_since(db, &candidate.job_id, &episode).await?;
    Ok(Some(UnresumedChild {
        issue_id: candidate.issue_id,
        issue_uri: candidate.issue_uri,
        node_uri: candidate.node_uri,
        episode,
        run,
        refusals,
        resume_hold,
        given_up_reason: given_up.map(|given_up| given_up.reason).unwrap_or_default(),
    }))
}

async fn tell_unresumed_watchers(
    db: &LocalDb,
    child: &UnresumedChild,
) -> Result<Vec<String>, String> {
    tell_child_watchers(
        db,
        &ChildFact {
            issue_id: &child.issue_id,
            issue_uri: &child.issue_uri,
            node_uri: &child.node_uri,
            key: child.key(),
            fingerprint: child.fingerprint(),
            wake: if child.resume_hold.is_some() {
                cairn_attention::push::Wake::Passive
            } else {
                cairn_attention::push::Wake::Wake
            },
        },
    )
    .await
}

async fn withdraw_settled(db: &LocalDb, standing: &[UnresumedChild]) -> Result<usize, String> {
    let pending = db
        .query_all(
            "SELECT id, key FROM attention_pushes
              WHERE key LIKE ?1 AND delivered_event_id IS NULL AND retired_at IS NULL",
            (format!("{CHILD_UNRESUMED_PUSH_PREFIX}:%"),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("unresumed-child sweep failed to load its pushes: {error}"))?;
    let standing: HashSet<String> = standing.iter().map(UnresumedChild::key).collect();
    let mut withdrawn = 0;
    for (id, key) in pending {
        if standing.contains(&key) {
            continue;
        }
        delete_pending_by_id(db, &id)
            .await
            .map_err(|error| format!("unresumed-child sweep failed to withdraw {key}: {error}"))?;
        withdrawn += 1;
    }
    Ok(withdrawn)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct UnresumedSweep {
    pub(crate) told: Vec<(String, Vec<String>)>,
    pub(crate) withdrawn: usize,
}

pub(crate) async fn sweep_unresumed_in(
    db: &LocalDb,
    claimed: &HashSet<String>,
) -> Result<UnresumedSweep, String> {
    let standing = unresumed_children(db, claimed).await?;
    let mut sweep = UnresumedSweep::default();
    for child in &standing {
        match tell_unresumed_watchers(db, child).await {
            Ok(recipients) if recipients.is_empty() => {}
            Ok(recipients) => sweep.told.push((child.node_uri.clone(), recipients)),
            Err(error) => {
                log::warn!(
                    "unresumed-child notice for {} failed: {error}",
                    child.node_uri
                );
            }
        }
    }
    sweep.withdrawn = withdraw_settled(db, &standing).await?;
    Ok(sweep)
}

pub(crate) async fn sweep_unresumed_children(orch: &Orchestrator) -> UnresumedSweep {
    let sweep = match sweep_unresumed_in(&orch.db.local, &orch.claimed_launch_job_ids()).await {
        Ok(sweep) => sweep,
        Err(error) => {
            log::error!("{error}");
            return UnresumedSweep::default();
        }
    };
    let mut roused = Vec::new();
    for (node_uri, recipients) in &sweep.told {
        log::info!(
            "unresumed child {node_uri}: its restart resume gave up, telling {} watcher(s)",
            recipients.len()
        );
        for recipient in recipients {
            if !roused.contains(recipient) {
                roused.push(recipient.clone());
            }
        }
    }
    if !roused.is_empty() {
        wake_recipients(orch, &roused, "unresumed-child");
    }
    if sweep.withdrawn > 0 {
        orch.notifier.emit_change("attention_pushes");
        log::info!(
            "withdrew {} unresumed-child notice(s) whose episode ended",
            sweep.withdrawn
        );
    }
    sweep
}

pub(crate) async fn render_unresumed_push_body(
    orch: &Orchestrator,
    recipient_job_id: &str,
    node_uri: &str,
) -> Option<String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, recipient_job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let now = chrono::Utc::now().timestamp();
    let standing = unresumed_children(&db, &orch.claimed_launch_job_ids())
        .await
        .ok()?;
    let node_uri = cairn_uri::canonicalize_uri_identity(node_uri);
    match standing
        .into_iter()
        .find(|child| cairn_uri::canonicalize_uri_identity(&child.node_uri) == node_uri)
    {
        Some(child) => Some(child.render(now)),
        None => Some(format!(
            "Child `{node_uri}` was reported with unfinished work nothing was running. It is no \
             longer in that state: it has since started a turn, or something is about to resume \
             it, or its issue has resolved. Nothing is owed here unless you want to check what \
             it did in between."
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GivenUpShape {
    Task,
    ChildNode,
    TopLevel,
}

pub(crate) fn tell_cut_resume_given_up(
    orch: &Orchestrator,
    job_id: &str,
    head_turn_id: &str,
    turn_id: &str,
    reason: &str,
    now: i64,
) -> bool {
    let short = &job_id[..job_id.len().min(8)];
    let shape = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let job_id = job_id.to_string();
        let turn_id = turn_id.to_string();
        move || async move {
            let shape = db
                .query_opt(
                    "SELECT j.parent_job_id IS NOT NULL,
                            COALESCE(i.parent_issue_id IS NOT NULL
                                     OR i.parent_thread_id IS NOT NULL, 0)
                       FROM jobs j LEFT JOIN issues i ON i.id = j.issue_id
                      WHERE j.id = ?1",
                    (job_id,),
                    |row| Ok((row.i64(0)? != 0, row.i64(1)? != 0)),
                )
                .await
                .map_err(|error| error.to_string())?;
            let cut = crate::runs::queries::describe_cut(&db, &turn_id).await;
            Ok::<_, String>(shape.map(|shape| (shape, cut)))
        }
    });
    let (shape, cut) = match shape {
        Ok(Some(((true, _), cut))) => (GivenUpShape::Task, cut),
        Ok(Some(((false, true), cut))) => (GivenUpShape::ChildNode, cut),
        Ok(Some(((false, false), cut))) => (GivenUpShape::TopLevel, cut),
        Ok(None) => return true,
        Err(error) => {
            log::warn!("could not tell anyone job {short}'s cut-turn resume gave up: {error}");
            return false;
        }
    };
    match shape {
        GivenUpShape::Task => {
            match crate::execution::delegation::runtime::operator_park::after_cut_resume_given_up(
                orch,
                job_id,
                head_turn_id,
                &format!("{cut}; {reason}"),
            ) {
                Ok(told) => {
                    if !told {
                        log::info!(
                            "task {short} is parked for its spawner and not yet reported; the \
                             next pass looks again"
                        );
                    }
                    told
                }
                Err(error) => {
                    log::warn!("could not park task {short} for its spawner: {error}");
                    false
                }
            }
        }
        GivenUpShape::ChildNode => {
            log::info!(
                "child {short}'s cut-turn resume gave up on turn {turn_id}; its parent's \
                 watchers are told by the unresumed-child sweep"
            );
            true
        }
        GivenUpShape::TopLevel => {
            let reported = cairn_core_base::storage::run_db_blocking({
                let db = orch.db.local.clone();
                let job_id = job_id.to_string();
                let reason = format!(
                    "{cut}, and Cairn gave up resuming it: {reason}. Send it a message to \
                     continue it"
                );
                move || async move {
                    db.write(|conn| {
                        let job_id = job_id.clone();
                        let reason = reason.clone();
                        Box::pin(async move {
                            cairn_db::stored_status::notifications::launch_refused(
                                conn, &job_id, &reason, now,
                            )
                            .await
                        })
                    })
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
                }
            });
            match reported {
                Ok(()) => true,
                Err(error) => {
                    log::warn!(
                        "could not tell the operator job {short}'s cut-turn resume gave up: \
                         {error}"
                    );
                    false
                }
            }
        }
    }
}
