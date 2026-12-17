use cairn_core::github::reachability::{self, ForgeUnreachable};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::messages::queued::DeliveryUrgency;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_workflow::pr_publish_attempts::{list_publish_attempts, PublishAttemptRow};

use super::create_pr::{GatedAct, PrGate};

pub const FORGE_RETRY_BACKOFF_SECS: [i64; 4] = [60, 120, 300, 600];

const STALE_CLAIM_SECS: i64 = 15 * 60;

const ATTEMPT_DEADLINE_SECS: i64 = 5 * 60;
const _: () = assert!(ATTEMPT_DEADLINE_SECS < STALE_CLAIM_SECS);

pub(crate) const CLAIM_LOST: &str =
    "the held publication's claim was taken by another settlement pass";

pub(crate) struct ClaimFence<'a> {
    db: &'a LocalDb,
    mr_id: &'a str,
    token: &'a str,
}

impl ClaimFence<'_> {
    pub(crate) async fn check(&self) -> Result<(), String> {
        match self
            .db
            .query_opt_text(
                "SELECT id FROM merge_requests WHERE id = ?1 AND prose_hold_claim = ?2",
                (self.mr_id.to_string(), self.token.to_string()),
            )
            .await
        {
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err(CLAIM_LOST.to_string()),
            Err(error) => Err(format!("the claim could not be read: {error}")),
        }
    }
}

fn backoff_after(failures: usize) -> i64 {
    FORGE_RETRY_BACKOFF_SECS[failures
        .saturating_sub(1)
        .min(FORGE_RETRY_BACKOFF_SECS.len() - 1)]
}

fn utc(unix_seconds: i64) -> String {
    chrono::DateTime::from_timestamp(unix_seconds, 0)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| unix_seconds.to_string())
}

fn pr_label(pr_number: Option<i32>) -> String {
    pr_number
        .map(|number| format!("PR #{number}"))
        .unwrap_or_else(|| "the pull request".to_string())
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

static ARMED: std::sync::LazyLock<tokio::sync::Notify> =
    std::sync::LazyLock::new(tokio::sync::Notify::new);

pub fn arm() {
    ARMED.notify_one();
}

pub(crate) fn held_reply(
    unreachable: &ForgeUnreachable,
    version: i32,
    pr_number: Option<i32>,
) -> String {
    let pr = pr_label(pr_number);
    format!(
        "{} Version {version} was saved here and its publication is held: {pr} on GitHub still \
         shows the previous version, and Cairn publishes this one when GitHub answers (unless \
         {pr} merged or closed meanwhile, which you will be told).",
        unreachable.sentence()
    )
}

async fn merge_request_for_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<(std::sync::Arc<LocalDb>, super::MrContext), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let owned = job_id.to_string();
    let mr = db
        .read(|conn| {
            let job_id = owned.clone();
            Box::pin(async move {
                cairn_core::merge_requests::context::query_mr_context_for_create_pr_artifact_job(
                    conn, &job_id,
                )
                .await
            })
        })
        .await
        .map_err(|error| format!("Failed to resolve merge request: {error}"))?
        .ok_or_else(|| format!("job {job_id} has no pull request"))?;
    Ok((db, mr))
}

pub async fn hold_prose_for_job(
    orch: &Orchestrator,
    job_id: &str,
    artifact_id: &str,
    version: i32,
    unreachable: &ForgeUnreachable,
) -> Result<String, String> {
    reachability::note_unreachable(unreachable);
    let (db, mr) = merge_request_for_job(orch, job_id).await?;
    db.execute(
        "UPDATE merge_requests
            SET prose_hold_state = CASE WHEN prose_hold_state = 'publishing'
                                        THEN 'publishing' ELSE 'held' END,
                prose_hold_artifact_id = ?2, prose_hold_since = ?3, prose_hold_reason = ?4
          WHERE id = ?1",
        params![
            mr.mr_id.as_str(),
            artifact_id,
            now(),
            unreachable.sentence()
        ],
    )
    .await
    .map_err(|error| format!("Failed to record the held publication: {error}"))?;
    arm();
    Ok(held_reply(unreachable, version, mr.github_pr_number))
}

pub async fn clear_prose_hold_through(orch: &Orchestrator, job_id: &str, version: i32) {
    let cleared = async {
        let (db, mr) = merge_request_for_job(orch, job_id).await?;
        clear_through(&db, &mr.mr_id, version, None).await
    }
    .await;
    if let Err(error) = cleared {
        log::warn!("held publication of job {job_id} not cleared: {error}");
    }
}

async fn clear_through(
    db: &LocalDb,
    mr_id: &str,
    version: i32,
    token: Option<&str>,
) -> Result<(), String> {
    db.execute(
        "UPDATE merge_requests
            SET prose_hold_state = NULL, prose_hold_artifact_id = NULL, prose_hold_since = NULL,
                prose_hold_reason = NULL, prose_hold_claimed_at = NULL, prose_hold_claim = NULL
          WHERE id = ?1 AND prose_hold_state IN ('held', 'publishing')
            AND COALESCE((SELECT version FROM artifacts WHERE id = prose_hold_artifact_id), 0) <= ?2
            AND (?3 IS NULL OR prose_hold_claim = ?3)",
        params![mr_id, version, token],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn prose_hold_line(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, job_id)
        .await
        .ok()?;
    let row = db
        .query_opt(
            "SELECT prose_hold_state, prose_hold_since, prose_hold_reason, github_pr_number
               FROM merge_requests WHERE job_id = ?1 AND prose_hold_state IS NOT NULL
              ORDER BY updated_at DESC LIMIT 1",
            (job_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_i64(1)?,
                    row.opt_text(2)?,
                    row.opt_i64(3)?,
                ))
            },
        )
        .await
        .ok()??;
    let (state, since, reason, pr_number) = row;
    let pr = pr_label(pr_number.map(|number| number as i32));
    let since = since
        .map(utc)
        .unwrap_or_else(|| "an unknown time".to_string());
    Some(match state.as_str() {
        "held" | "publishing" => format!(
            "Publication pending since {since}: this version is saved but {pr} on GitHub still \
             shows the previous one. {} Cairn publishes it when GitHub answers.",
            reason.unwrap_or_default()
        ),
        _ => format!(
            "A version saved at {since}, while GitHub could not be reached, was never published: \
             {}. It stays in this artifact's history.",
            reason.unwrap_or_else(|| format!("{pr} resolved first"))
        ),
    })
}

struct HeldRow {
    mr_id: String,
    job_id: String,
    artifact_id: String,
    issue_id: Option<String>,
    reason: Option<String>,
}

async fn rows_in_state(db: &LocalDb, states: &str) -> Vec<HeldRow> {
    db.query_all(
        format!(
            "SELECT id, job_id, prose_hold_artifact_id, issue_id, prose_hold_reason
               FROM merge_requests WHERE prose_hold_state IN ({states})"
        ),
        (),
        |row| {
            Ok(HeldRow {
                mr_id: row.text(0)?,
                job_id: row.text(1)?,
                artifact_id: row.opt_text(2)?.unwrap_or_default(),
                issue_id: row.opt_text(3)?,
                reason: row.opt_text(4)?,
            })
        },
    )
    .await
    .unwrap_or_else(|error| {
        log::warn!("forge settlement: could not read held publications: {error}");
        Vec::new()
    })
}

async fn held_chain(db: &LocalDb, artifact_id: &str) -> String {
    db.query_opt_text(
        "SELECT COALESCE(output_name, artifact_type) FROM artifacts WHERE id = ?1",
        (artifact_id.to_string(),),
    )
    .await
    .ok()
    .flatten()
    .unwrap_or_else(|| "create-pr".to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldOutcome {
    Published,
    StillHeld,
    Claimed,
    Moot(String),
    Blocked(String),
}

pub(crate) async fn claim(db: &LocalDb, mr_id: &str) -> Option<String> {
    let at = now();
    let token = uuid::Uuid::new_v4().to_string();
    let claimed = db
        .execute(
            "UPDATE merge_requests
                SET prose_hold_state = 'publishing', prose_hold_claimed_at = ?2,
                    prose_hold_claim = ?4
              WHERE id = ?1 AND (prose_hold_state = 'held'
                    OR (prose_hold_state = 'publishing'
                        AND COALESCE(prose_hold_claimed_at, 0) < ?3))",
            params![mr_id, at, at - STALE_CLAIM_SECS, token.as_str()],
        )
        .await
        .is_ok_and(|claimed| claimed == 1);
    claimed.then_some(token)
}

async fn release(db: &LocalDb, mr_id: &str, token: &str, reason: Option<&str>) {
    if let Err(error) = db
        .execute(
            "UPDATE merge_requests
                SET prose_hold_state = 'held', prose_hold_claimed_at = NULL,
                    prose_hold_claim = NULL,
                    prose_hold_reason = COALESCE(?3, prose_hold_reason)
              WHERE id = ?1 AND prose_hold_state = 'publishing' AND prose_hold_claim = ?2",
            params![mr_id, token, reason],
        )
        .await
    {
        log::warn!("forge settlement: claim on {mr_id} not released: {error}");
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub(crate) async fn settle_as_claimant(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
    token: &str,
) -> HeldOutcome {
    let row = rows_in_state(db, "'held', 'publishing'")
        .await
        .into_iter()
        .find(|row| row.mr_id == mr_id);
    match row {
        Some(row) => settle_claimed(orch, db, &row, token).await,
        None => HeldOutcome::Claimed,
    }
}

async fn settle_claimed(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &HeldRow,
    token: &str,
) -> HeldOutcome {
    let deadline = std::time::Duration::from_secs(ATTEMPT_DEADLINE_SECS as u64);
    match tokio::time::timeout(deadline, attempt_claimed(orch, db, row, token)).await {
        Ok(outcome) => outcome,
        Err(_) => {
            let reason = "the settlement attempt ran past its deadline; the next pass retries it";
            release(db, &row.mr_id, token, Some(reason)).await;
            HeldOutcome::StillHeld
        }
    }
}

async fn attempt_claimed(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &HeldRow,
    token: &str,
) -> HeldOutcome {
    let fence = ClaimFence {
        db,
        mr_id: &row.mr_id,
        token,
    };
    if fence.check().await.is_err() {
        return HeldOutcome::Claimed;
    }
    // WHY: a GitHub-side merge between this read and the edit cannot be excluded;
    // the late-merge restore repairs it.
    match super::create_pr::ensure_pr_artifact_writable(
        orch,
        &row.job_id,
        true,
        GatedAct::ProseSync,
    )
    .await
    {
        Ok(PrGate::Unreachable(_)) => {
            release(db, &row.mr_id, token, None).await;
            HeldOutcome::StillHeld
        }
        Ok(PrGate::Writable) => {
            let chain = held_chain(db, &row.artifact_id).await;
            let published = async {
                let (id, version, data) =
                    super::create_pr::latest_artifact_version(orch, &row.job_id, &chain).await?;
                let title = data
                    .get("title")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| format!("create-pr artifact version {version} has no title"))?;
                let body = data.get("body").and_then(serde_json::Value::as_str);
                super::create_pr::sync_pr_prose(
                    orch,
                    &row.job_id,
                    &id,
                    title,
                    body,
                    None,
                    Some(&fence),
                )
                .await?;
                Ok::<_, String>(version)
            }
            .await;
            match published {
                Err(error) if error == CLAIM_LOST => HeldOutcome::Claimed,
                Ok(version) => {
                    if let Err(error) = clear_through(db, &row.mr_id, version, Some(token)).await {
                        log::warn!(
                            "forge settlement: hold on {} not cleared: {error}",
                            row.mr_id
                        );
                    }
                    release(db, &row.mr_id, token, None).await;
                    HeldOutcome::Published
                }
                Err(error) => match ForgeUnreachable::from_command_failure(&error) {
                    Some(unreachable) => {
                        reachability::note_unreachable(&unreachable);
                        release(db, &row.mr_id, token, Some(&unreachable.sentence())).await;
                        HeldOutcome::StillHeld
                    }
                    None => {
                        release(db, &row.mr_id, token, Some(&error)).await;
                        HeldOutcome::Blocked(error)
                    }
                },
            }
        }
        Err(refusal) => match super::create_pr::recorded_seal(db, &row.mr_id).await {
            Ok(Some(_)) => HeldOutcome::Claimed,
            _ => {
                release(db, &row.mr_id, token, Some(&refusal)).await;
                HeldOutcome::Blocked(refusal)
            }
        },
    }
}

fn moot_notice(reason: &str, version: Option<i32>, node_uri: Option<&str>) -> String {
    let version = version
        .map(|version| format!("create-pr version {version}"))
        .unwrap_or_else(|| "the create-pr version".to_string());
    let (artifact, executions, continuity) = match node_uri {
        Some(node) => (
            format!(" (`{node}/create-pr`)"),
            super::create_pr::issue_uri_of(node)
                .map(|issue| format!("{issue}/executions"))
                .unwrap_or_else(|| "cairn://p/PROJECT/NUMBER/executions".to_string()),
            node.to_string(),
        ),
        None => (
            String::new(),
            "cairn://p/PROJECT/NUMBER/executions".to_string(),
            "<the node's URI>".to_string(),
        ),
    };
    format!(
        "{reason}. That was {version}{artifact}: it was not published, the pull request keeps the \
         write-up it resolved with, and the saved version stays in the artifact's history. \
         Nothing was reopened. Follow-up work goes in a new execution with continuity \
         (`{executions}`, payload {{continuity:\"{continuity}\"}}) or a new issue."
    )
}

async fn artifact_version(db: &LocalDb, artifact_id: &str) -> Option<i32> {
    db.query_opt(
        "SELECT version FROM artifacts WHERE id = ?1",
        (artifact_id.to_string(),),
        |row| row.i64(0),
    )
    .await
    .ok()
    .flatten()
    .map(|version| version as i32)
}

pub(crate) fn moot_notice_key(mr_id: &str, artifact_id: &str, job: &str) -> String {
    format!("forge-hold-moot:{mr_id}:{artifact_id}:{job}")
}

async fn deliver_moot(orch: &Orchestrator, db: &LocalDb, row: &HeldRow) -> Result<(), String> {
    let reason = row
        .reason
        .clone()
        .unwrap_or_else(|| "The pull request resolved first".to_string());
    let version = artifact_version(db, &row.artifact_id).await;
    let node_uri = cairn_core::messages::delivery::node_uri_for_job(db, &row.job_id).await;
    let notice = moot_notice(&reason, version, node_uri.as_deref());
    let parent = match row.issue_id.as_deref() {
        Some(issue) => cairn_core::internal::orchestrator::parent_wake::load_parent_job(db, issue)
            .ok()
            .flatten(),
        None => None,
    };
    let mut recipients = vec![(row.job_id.clone(), DeliveryUrgency::Passive)];
    if let Some(parent) = parent.filter(|parent| parent != &row.job_id) {
        recipients.push((parent, DeliveryUrgency::Queue));
    }
    for (job, urgency) in recipients {
        cairn_core::messages::delivery::queue_system_direct_once_to_job(
            orch,
            &job,
            &notice,
            urgency,
            &moot_notice_key(&row.mr_id, &row.artifact_id, &job),
        )
        .map_err(|error| format!("moot notice to {job} not queued: {error}"))?;
    }
    db.execute(
        "UPDATE merge_requests SET prose_hold_state = 'moot' WHERE id = ?1 AND prose_hold_state = 'mooting'",
        params![row.mr_id.as_str()],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn settle_held_prose(orch: &Orchestrator, db: &LocalDb) -> Vec<(String, HeldOutcome)> {
    let mut outcomes = Vec::new();
    for row in rows_in_state(db, "'held', 'publishing'").await {
        let outcome = match claim(db, &row.mr_id).await {
            Some(token) => settle_claimed(orch, db, &row, &token).await,
            None => HeldOutcome::Claimed,
        };
        if outcome != HeldOutcome::Claimed {
            outcomes.push((row.mr_id, outcome));
        }
    }
    for row in rows_in_state(db, "'mooting'").await {
        match deliver_moot(orch, db, &row).await {
            Ok(()) => outcomes.push((row.mr_id, HeldOutcome::Moot(row.reason.unwrap_or_default()))),
            Err(error) => log::warn!("forge settlement: {error}"),
        }
    }
    outcomes
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Waiter {
    job: String,
    since_ms: i64,
}

fn parse_waiters(text: Option<&str>) -> Vec<Waiter> {
    text.and_then(|text| serde_json::from_str(text).ok())
        .unwrap_or_default()
}

async fn update_waiters(
    db: &LocalDb,
    mr_id: &str,
    change: impl Fn(&mut Vec<Waiter>) + Send + Sync + Clone + 'static,
) -> Result<(), String> {
    let mr_id = mr_id.to_string();
    db.write(|conn| {
        let (mr_id, change) = (mr_id.clone(), change.clone());
        Box::pin(async move {
            let current = cairn_core_base::storage::query_opt_text_conn(
                conn,
                "SELECT forge_waiters FROM merge_requests WHERE id = ?1",
                (mr_id.as_str(),),
            )
            .await?;
            let mut waiters = parse_waiters(current.as_deref());
            change(&mut waiters);
            let text =
                (!waiters.is_empty()).then(|| serde_json::to_string(&waiters).unwrap_or_default());
            conn.execute(
                "UPDATE merge_requests SET forge_waiters = ?2 WHERE id = ?1",
                params![mr_id.as_str(), text.as_deref()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn refused_for_unreachable_forge(
    orch: &Orchestrator,
    pr_job_id: &str,
    caller_job: Option<&str>,
    action: &str,
    error: String,
) -> String {
    let Some(unreachable) = ForgeUnreachable::from_command_failure(&error) else {
        return error;
    };
    reachability::note_unreachable(&unreachable);
    let sentence = unreachable.sentence();
    let rest = error.replacen(&sentence, "GitHub was unreachable", 1);
    let mut reply = format!("{sentence}\n{rest}");
    let Some(caller) = caller_job else {
        return reply;
    };
    match wait_for_forge(orch, pr_job_id, caller).await {
        Ok(()) => reply.push_str(&format!(
            "\nCairn did not retry the {action}. This node is told once, when GitHub next \
             answers; send the {action} again then."
        )),
        Err(error) => log::warn!("forge waiter for {caller} not recorded: {error}"),
    }
    reply
}

pub async fn wait_for_forge(
    orch: &Orchestrator,
    pr_job_id: &str,
    caller_job: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, pr_job_id)
        .await
        .map_err(|error| error.to_string())?;
    let mr = super::try_resolve_mr_context_for_job(&db, pr_job_id)
        .await?
        .ok_or_else(|| format!("job {pr_job_id} has no pull request"))?;
    let caller = caller_job.to_string();
    let since_ms = chrono::Utc::now().timestamp_millis();
    update_waiters(&db, &mr.mr_id, move |waiters| {
        if !waiters.iter().any(|waiter| waiter.job == caller) {
            waiters.push(Waiter {
                job: caller.clone(),
                since_ms,
            });
        }
    })
    .await?;
    arm();
    Ok(())
}

async fn job_exists(db: &LocalDb, job: &str) -> bool {
    db.query_opt_text("SELECT id FROM jobs WHERE id = ?1", (job.to_string(),))
        .await
        .map(|found| found.is_some())
        .unwrap_or(true)
}

pub async fn wake_forge_waiters(
    orch: &Orchestrator,
    db: &LocalDb,
    answered_ms: Option<i64>,
    probe: bool,
) -> Vec<String> {
    let rows = db
        .query_all(
            "SELECT id, job_id, github_pr_number, forge_waiters FROM merge_requests
              WHERE forge_waiters IS NOT NULL",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_i64(2)?.map(|number| number as i32),
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .unwrap_or_default();
    let mut told = Vec::new();
    for (mr_id, job_id, pr_number, waiters) in rows {
        let waiters = parse_waiters(waiters.as_deref());
        let mut answered_ms = answered_ms;
        let earliest = waiters.iter().map(|waiter| waiter.since_ms).min();
        if probe
            && earliest.is_some_and(|since| answered_ms.is_none_or(|at| at < since))
            && crate::actions::refresh::pr_snapshot_for_job(
                orch,
                &job_id,
                Some(std::time::Instant::now()),
            )
            .await
            .is_ok()
        {
            answered_ms = reachability::last_answered_ms();
        }
        let due: Vec<_> = waiters
            .into_iter()
            .filter(|waiter| answered_ms.is_some_and(|at| at >= waiter.since_ms))
            .collect();
        if due.is_empty() {
            continue;
        }
        let node_uri = cairn_core::messages::delivery::node_uri_for_job(db, &job_id).await;
        let artifact = node_uri
            .map(|node| format!(" (`{node}/create-pr`)"))
            .unwrap_or_default();
        let notice = format!(
            "GitHub answers again: Cairn reached it after {}'s{artifact} action could not. \
             Nothing was retried for you; send the action again if it is still wanted.",
            pr_label(pr_number)
        );
        let mut settled = Vec::new();
        for waiter in due {
            let key = format!("forge-answered:{mr_id}:{}:{}", waiter.job, waiter.since_ms);
            match cairn_core::messages::delivery::queue_system_direct_once_to_job(
                orch,
                &waiter.job,
                &notice,
                DeliveryUrgency::Queue,
                &key,
            ) {
                Ok(()) => {
                    told.push(waiter.job.clone());
                    settled.push(waiter);
                }
                Err(error) if !job_exists(db, &waiter.job).await => {
                    log::info!(
                        "forge waiter {} dropped, its node is gone: {error}",
                        waiter.job
                    );
                    settled.push(waiter);
                }
                Err(error) => log::warn!("forge waiter {} not told: {error}", waiter.job),
            }
        }
        if let Err(error) = update_waiters(db, &mr_id, move |waiters| {
            waiters.retain(|waiter| !settled.contains(waiter));
        })
        .await
        {
            log::warn!("forge waiters on {mr_id} not cleared: {error}");
        }
    }
    told
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeRetry {
    pub unreachable: ForgeUnreachable,
    pub failures: usize,
    pub failed_at: i64,
    pub next_at: i64,
}

impl ForgeRetry {
    pub fn line(&self) -> String {
        format!(
            "Waiting on GitHub: the last {} could not reach it ({}). Cairn tries again by \
             itself at {}, or as soon as GitHub answers.",
            match self.failures {
                1 => "attempt".to_string(),
                n => format!("{n} attempts"),
            },
            self.unreachable.cause,
            utc(self.next_at)
        )
    }

    fn due(&self, now: i64, answered_ms: Option<i64>) -> bool {
        now >= self.next_at || answered_ms.is_some_and(|at| at > self.failed_at * 1000)
    }
}

pub fn forge_retry_for(attempts: &[PublishAttemptRow]) -> Option<ForgeRetry> {
    let mut transport = attempts.iter().map_while(|attempt| {
        (attempt.outcome.as_deref() == Some("failed"))
            .then_some(attempt.detail.as_deref())
            .flatten()
            .and_then(ForgeUnreachable::from_command_failure)
            .map(|unreachable| (attempt, unreachable))
    });
    let (latest, unreachable) = transport.next()?;
    let failures = 1 + transport.count();
    let failed_at = latest.settled_at.unwrap_or(latest.started_at);
    Some(ForgeRetry {
        unreachable,
        failures,
        failed_at,
        next_at: failed_at + backoff_after(failures),
    })
}

async fn forge_waiting_pr_runs(orch: &Orchestrator, db: &LocalDb) -> Vec<(String, ForgeRetry)> {
    let failed = db
        .query_all(
            "SELECT id FROM action_runs WHERE status = 'failed' AND action_config_id = 'builtin:pr'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap_or_default();
    let mut waiting = Vec::new();
    for id in failed {
        let Ok(attempts) = list_publish_attempts(db, &id).await else {
            continue;
        };
        let Some(retry) = forge_retry_for(&attempts) else {
            continue;
        };
        if cairn_core::execution::advancement::validate_pr_publish_retry(orch, &id)
            .await
            .is_ok()
        {
            waiting.push((id, retry));
        }
    }
    waiting
}

pub async fn retry_unreachable_pr_publications(
    orch: &Orchestrator,
    db: &LocalDb,
    now: i64,
    answered_ms: Option<i64>,
) -> Vec<String> {
    let mut retried = Vec::new();
    for (id, retry) in forge_waiting_pr_runs(orch, db).await {
        if !retry.due(now, answered_ms) {
            continue;
        }
        match cairn_core::execution::advancement::retry_pr_publish(orch, &id).await {
            Ok(()) => {
                log::info!("retrying PR publication {id}, which could not reach GitHub");
                retried.push(id);
            }
            Err(error) => log::debug!("PR publication {id} not retried: {error}"),
        }
    }
    retried
}

#[derive(Debug, Default)]
pub struct ForgeSettlement {
    pub held: Vec<(String, HeldOutcome)>,
    pub told: Vec<String>,
    pub retried: Vec<String>,
}

pub async fn settle_forge_waits(orch: &Orchestrator, probe: bool) -> ForgeSettlement {
    let mut settlement = ForgeSettlement::default();
    for db in orch.db.all_dbs().await {
        settlement.held.extend(settle_held_prose(orch, &db).await);
        let answered = reachability::last_answered_ms();
        settlement
            .told
            .extend(wake_forge_waiters(orch, &db, answered, probe).await);
        let answered = reachability::last_answered_ms();
        settlement
            .retried
            .extend(retry_unreachable_pr_publications(orch, &db, now(), answered).await);
    }
    settlement
}

pub async fn anything_pending(orch: &Orchestrator) -> bool {
    for db in orch.db.all_dbs().await {
        let rows = db
            .query_opt_text(
                "SELECT id FROM merge_requests
                  WHERE prose_hold_state IN ('held', 'publishing', 'mooting')
                     OR forge_waiters IS NOT NULL
                  LIMIT 1",
                (),
            )
            .await;
        if !matches!(rows, Ok(None)) {
            return true;
        }
        if !forge_waiting_pr_runs(orch, &db).await.is_empty() {
            return true;
        }
    }
    false
}

async fn sleep_while(pending: bool, seconds: i64) {
    if pending {
        tokio::time::sleep(std::time::Duration::from_secs(seconds as u64)).await;
    } else {
        std::future::pending::<()>().await;
    }
}

pub async fn run_forge_settlement(
    orch: Orchestrator,
    mut on_pass: impl FnMut(bool, &ForgeSettlement) + Send,
) {
    let mut answered = reachability::subscribe();
    let mut quiet = 0usize;
    let mut pass = Some(false);
    loop {
        if let Some(probe) = pass.take() {
            let settlement = settle_forge_waits(&orch, probe).await;
            on_pass(probe, &settlement);
        }
        let pending = anything_pending(&orch).await;
        if !pending {
            quiet = 0;
        }
        tokio::select! {
            changed = answered.changed() => {
                if changed.is_err() {
                    return;
                }
                quiet = 0;
                pass = Some(false);
            }
            () = ARMED.notified() => {}
            () = sleep_while(pending, backoff_after(quiet + 1)) => {
                quiet += 1;
                pass = Some(true);
            }
        }
    }
}

pub fn spawn_forge_settlement(orch: Orchestrator) {
    cairn_common::task::spawn(run_forge_settlement(orch, |probe, settlement| {
        if !settlement.held.is_empty()
            || !settlement.told.is_empty()
            || !settlement.retried.is_empty()
        {
            log::info!("forge settlement (probe: {probe}): {settlement:?}");
        }
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt(attempt: i64, outcome: &str, detail: &str, settled_at: i64) -> PublishAttemptRow {
        PublishAttemptRow {
            id: format!("a{attempt}"),
            action_run_id: "pr".into(),
            cycle: 1,
            attempt,
            input_revision: None,
            outcome: Some(outcome.into()),
            detail: Some(detail.into()),
            started_at: settled_at - 5,
            settled_at: Some(settled_at),
        }
    }

    const CONNECT: &str = "git push failed: fatal: unable to access \
        'https://github.com/o/r.git/': Failed to connect to github.com port 443 after 75000 ms";

    #[test]
    fn a_transport_failed_publication_backs_off_and_answers_wake_it() {
        let one = forge_retry_for(&[attempt(1, "failed", CONNECT, 1_000)]).unwrap();
        assert_eq!((one.failures, one.next_at), (1, 1_060));
        let two = forge_retry_for(&[
            attempt(2, "failed", CONNECT, 2_000),
            attempt(1, "failed", CONNECT, 1_000),
        ])
        .unwrap();
        assert_eq!((two.failures, two.next_at), (2, 2_120));
        assert!(!two.due(2_100, None), "backoff not yet run out");
        assert!(two.due(2_120, None), "backoff run out");
        assert!(two.due(2_001, Some(2_000_500)), "GitHub answered since");
        assert!(
            !two.due(2_001, Some(1_999_000)),
            "an answer before the failure"
        );
        assert!(
            two.line().contains("last 2 attempts could not reach it"),
            "{}",
            two.line()
        );

        let many: Vec<_> = (1..=6)
            .rev()
            .map(|n| attempt(n, "failed", CONNECT, n * 1_000))
            .collect();
        assert_eq!(
            forge_retry_for(&many).unwrap().next_at,
            6_600,
            "capped at 10 minutes"
        );

        assert_eq!(
            forge_retry_for(&[attempt(
                1,
                "failed",
                "! [rejected] (non-fast-forward)",
                1_000
            )]),
            None
        );
        assert_eq!(
            forge_retry_for(&[
                attempt(2, "failed", "Authentication failed", 2_000),
                attempt(1, "failed", CONNECT, 1_000),
            ]),
            None,
            "the newest failure decides"
        );
    }
}
