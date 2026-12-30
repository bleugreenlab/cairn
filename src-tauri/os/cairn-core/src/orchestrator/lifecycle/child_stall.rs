use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_domain::ALREADY_TERMINAL_RECONCILED_REASON;

use super::child_attention::{tell_child_watchers, wake_recipients, ChildFact};
use super::watchdog_recovery::has_pending_resume_trigger_async;

pub(crate) use cairn_attention::push::CHILD_STALL_PUSH_PREFIX;

const RECOVERY_GRACE_SECS: i64 = 5 * 60;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct RecoveryDeath {
    pub(crate) sequence: i64,
    pub(crate) reason: String,
    pub(crate) closed_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct CurrentSession {
    pub(crate) id: String,
    pub(crate) status: String,
    pub(crate) replaced_by_id: Option<String>,
    pub(crate) created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum StallCause {
    NoSurvivingSession,
    SupersededSessionRetained { session_id: String },
}

impl StallCause {
    fn tag(&self) -> &'static str {
        match self {
            StallCause::NoSurvivingSession => "no-surviving-session",
            StallCause::SupersededSessionRetained { .. } => "superseded-session-retained",
        }
    }
}

#[doc(hidden)]
pub fn classify(current: Option<&CurrentSession>) -> Option<StallCause> {
    let Some(current) = current else {
        return Some(StallCause::NoSurvivingSession);
    };
    if current.status != "open" {
        return Some(StallCause::NoSurvivingSession);
    }
    if current.replaced_by_id.is_some() {
        return Some(StallCause::SupersededSessionRetained {
            session_id: current.id.clone(),
        });
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct StalledChild {
    #[doc(hidden)]
    pub job_id: String,
    pub(crate) issue_id: String,
    pub(crate) issue_uri: String,
    #[doc(hidden)]
    pub node_uri: String,
    #[doc(hidden)]
    pub cause: StallCause,
    #[doc(hidden)]
    pub deaths: Vec<RecoveryDeath>,
}

impl StalledChild {
    fn latest_death(&self) -> &RecoveryDeath {
        self.deaths
            .last()
            .expect("a stalled child is only built from at least one recovery death")
    }

    pub(crate) fn fingerprint(&self) -> String {
        format!(
            "{}:{}:{}",
            self.cause.tag(),
            self.deaths.len(),
            self.latest_death().closed_at
        )
    }

    pub(crate) fn render(&self, now: i64) -> String {
        let latest = self.latest_death();
        let mut out = format!(
            "Child `{}` has no viable session, and {} is still open.\n\n{}",
            self.node_uri,
            self.issue_uri,
            self.cause_sentence(latest, now)
        );
        if self.deaths.len() > 1 {
            let first = &self.deaths[0];
            out.push_str(&format!(
                " {} of its sessions have ended that way over {}, the first of them {}.",
                self.deaths.len(),
                crate::clock::format_elapsed(latest.closed_at.saturating_sub(first.closed_at)),
                crate::clock::host().age(first.closed_at, now),
            ));
        }
        out.push_str(
            "\n\nNothing will start another session for it on this account: provider-silence \
             recovery has already had its attempts, and this notice does not spend another. \
             Read the node and decide what the work needs.",
        );
        out
    }

    fn cause_sentence(&self, latest: &RecoveryDeath, now: i64) -> String {
        let ended = crate::clock::host().age(latest.closed_at, now);
        match &self.cause {
            StallCause::NoSurvivingSession => format!(
                "Every session it has held is terminal and none replaced the last one. \
                 Session {} ended {ended} — `{}`.",
                latest.sequence, latest.reason
            ),
            StallCause::SupersededSessionRetained { session_id } => format!(
                "Its current session `{session_id}` still reads `open`, but another session \
                 has already replaced it, so nothing can resume through it. \
                 Session {} ended {ended} — `{}`.",
                latest.sequence, latest.reason
            ),
        }
    }
}

// WHY: Drive from recovery deaths to avoid a correlated session seek for every job.
const CANDIDATE_SQL: &str = concat!(
    "SELECT DISTINCT j.id, j.status, j.current_session_id,
                                    i.id, p.key, i.number, e.seq, j.uri_segment
       FROM sessions s
       JOIN jobs j ON j.id = s.job_id
       JOIN issues i ON i.id = j.issue_id
       JOIN projects p ON p.id = i.project_id
       JOIN executions e ON e.id = j.execution_id
      WHERE s.terminal_reason = ?1
        AND s.closed_at IS NOT NULL
        AND j.parent_job_id IS NULL
        AND (i.parent_issue_id IS NOT NULL OR i.parent_thread_id IS NOT NULL)
        AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ", 'failed')"
);

struct Candidate {
    job_id: String,
    job_status: String,
    current_session_id: Option<String>,
    issue_id: String,
    issue_uri: String,
    node_uri: String,
}

#[doc(hidden)]
pub async fn stalled_children(db: &LocalDb, now: i64) -> Result<Vec<StalledChild>, String> {
    let candidates = db
        .query_all(
            CANDIDATE_SQL,
            (ALREADY_TERMINAL_RECONCILED_REASON,),
            |row| {
                let project_key = row.text(4)?;
                let number = row.i64(5)? as i32;
                let exec_seq = row.i64(6)? as i32;
                let segment = row.opt_text(7)?;
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.text(3)?,
                    cairn_uri::build_issue_uri(&project_key, number),
                    segment.map(|segment| {
                        cairn_uri::build_node_uri(&project_key, number, exec_seq, &segment)
                    }),
                ))
            },
        )
        .await
        .map_err(|error| format!("stalled-child sweep failed to load candidates: {error}"))?;

    let mut stalled = Vec::new();
    for (job_id, job_status, current_session_id, issue_id, issue_uri, node_uri) in candidates {
        let Some(node_uri) = node_uri else { continue };
        let candidate = Candidate {
            job_id,
            job_status,
            current_session_id,
            issue_id,
            issue_uri,
            node_uri,
        };
        if let Some(child) = evaluate(db, candidate, now).await? {
            stalled.push(child);
        }
    }
    Ok(stalled)
}

async fn evaluate(
    db: &LocalDb,
    candidate: Candidate,
    now: i64,
) -> Result<Option<StalledChild>, String> {
    if crate::orchestrator::wakes::job_is_terminal(&candidate.job_status) {
        return Ok(None);
    }
    let deaths = recovery_deaths(db, &candidate.job_id).await?;
    let Some(latest) = deaths.last() else {
        return Ok(None);
    };
    if now.saturating_sub(latest.closed_at) < RECOVERY_GRACE_SECS {
        return Ok(None);
    }
    if newest_terminal_reason(db, &candidate.job_id)
        .await?
        .as_deref()
        != Some(ALREADY_TERMINAL_RECONCILED_REASON)
    {
        return Ok(None);
    }
    let current = match candidate.current_session_id.as_deref() {
        Some(session_id) => current_session(db, session_id).await?,
        None => None,
    };
    if current
        .as_ref()
        .is_some_and(|current| latest.closed_at < current.created_at)
    {
        return Ok(None);
    }
    if has_pending_resume_trigger_async(db, &candidate.job_id).await? {
        return Ok(None);
    }
    let Some(cause) = classify(current.as_ref()) else {
        return Ok(None);
    };
    Ok(Some(StalledChild {
        job_id: candidate.job_id,
        issue_id: candidate.issue_id,
        issue_uri: candidate.issue_uri,
        node_uri: candidate.node_uri,
        cause,
        deaths,
    }))
}

async fn recovery_deaths(db: &LocalDb, job_id: &str) -> Result<Vec<RecoveryDeath>, String> {
    db.query_all(
        "SELECT sequence, terminal_reason, closed_at FROM sessions
          WHERE job_id = ?1 AND terminal_reason = ?2 AND closed_at IS NOT NULL
          ORDER BY closed_at ASC",
        (job_id.to_string(), ALREADY_TERMINAL_RECONCILED_REASON),
        |row| {
            Ok(RecoveryDeath {
                sequence: row.i64(0)?,
                reason: row.text(1)?,
                closed_at: row.i64(2)?,
            })
        },
    )
    .await
    .map_err(|error| format!("stalled-child sweep failed to load session deaths: {error}"))
}

async fn current_session(db: &LocalDb, session_id: &str) -> Result<Option<CurrentSession>, String> {
    db.query_opt(
        "SELECT id, status, replaced_by_id, created_at FROM sessions WHERE id = ?1 LIMIT 1",
        (session_id.to_string(),),
        |row| {
            Ok(CurrentSession {
                id: row.text(0)?,
                status: row.text(1)?,
                replaced_by_id: row.opt_text(2)?,
                created_at: row.i64(3)?,
            })
        },
    )
    .await
    .map_err(|error| format!("stalled-child sweep failed to load the current session: {error}"))
}

async fn newest_terminal_reason(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    db.query_opt(
        "SELECT terminal_reason FROM sessions
          WHERE job_id = ?1 AND closed_at IS NOT NULL
          ORDER BY closed_at DESC, rowid DESC LIMIT 1",
        (job_id.to_string(),),
        |row| row.opt_text(0),
    )
    .await
    .map(Option::flatten)
    .map_err(|error| format!("stalled-child sweep failed to load the newest transition: {error}"))
}

#[doc(hidden)]
pub async fn tell_watchers(db: &LocalDb, child: &StalledChild) -> Result<Vec<String>, String> {
    tell_child_watchers(
        db,
        &ChildFact {
            issue_id: &child.issue_id,
            issue_uri: &child.issue_uri,
            node_uri: &child.node_uri,
            key: format!("{CHILD_STALL_PUSH_PREFIX}:{}", child.issue_uri),
            fingerprint: child.fingerprint(),
            wake: cairn_attention::push::Wake::Wake,
        },
    )
    .await
}

pub(crate) async fn sweep_stalled_children(orch: &Orchestrator) -> usize {
    let now = chrono::Utc::now().timestamp();
    let mut told = 0;
    for db in orch.db.all_dbs().await {
        let stalled = match stalled_children(&db, now).await {
            Ok(stalled) => stalled,
            Err(error) => {
                log::error!("{error}");
                continue;
            }
        };
        for child in stalled {
            let recipients = match tell_watchers(&db, &child).await {
                Ok(recipients) => recipients,
                Err(error) => {
                    log::warn!(
                        "stalled-child notice for {} failed: {error}",
                        child.node_uri
                    );
                    continue;
                }
            };
            if recipients.is_empty() {
                continue;
            }
            told += 1;
            log::info!(
                "stalled child {}: {} recovery death(s), telling {} watcher(s)",
                child.node_uri,
                child.deaths.len(),
                recipients.len()
            );
            wake_recipients(orch, &recipients, "stalled-child");
        }
    }
    told
}

pub(crate) async fn render_stall_push_body(
    orch: &Orchestrator,
    recipient_job_id: &str,
    node_uri: &str,
) -> Option<String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, recipient_job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let now = chrono::Utc::now().timestamp();
    let stalled = stalled_children(&db, now).await.ok()?;
    match stalled.into_iter().find(|child| child.node_uri == node_uri) {
        Some(child) => Some(child.render(now)),
        None => Some(format!(
            "Child `{node_uri}` was reported with no viable session. It is no longer in that \
             state — it has been given a session again, or its issue has resolved. Nothing is \
             owed here unless you want to check what it did in between."
        )),
    }
}
