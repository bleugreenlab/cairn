//! The harness's repair of an ejected merge-queue head (tenet 1547;
//! docs/checks.md, "Harness: check-in, freeze and outcomes").
//!
//! The fix ends exactly once. An `approved` review at the repaired head
//! re-checks it in as the next fix round ([`on_review_verdict`]). Changes
//! requested (the recipe's one round is spent), a `declined` result, the
//! execution failing or being cancelled, the deadline passing, and the queue's
//! own escalation each escalate it ([`escalate`]): the execution is cancelled
//! and the filer is told once. Nothing tells the filer of a fix that opens.
//! The periodic [`sweep`] reads every open fix, so a launch, decline or
//! failure a crash cut off is finished on the next pass.

use std::sync::Arc;

use cairn_db::storage::merge_queue::{self as store, EntryPrecondition, EntryState, QueueEntry};
use cairn_db::storage::merge_queue_fixes::{self as fixes, FixState, NewFix, Opened, QueueFix};
use cairn_db::storage::LocalDb;

use super::ingress;
use super::ports::EjectionKind;
use crate::execution::review_verdicts::Approval;
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;

/// Why the harness escalated a fix, as its row and the filer's notice name it.
pub mod reason {
    pub const BUDGET_EXCEEDED: &str = "budget_exceeded";
    pub const DESIGN_INTENT: &str = "design_intent";
    pub const REVIEW_DECLINED: &str = "review_declined";
    pub const FIX_FAILED: &str = "fix_failed";
    pub const REENTRY_REFUSED: &str = "reentry_refused";
    pub const QUEUE_ESCALATED: &str = "queue_escalated";
    pub const PIN_BUMP_RETURNED: &str = "pin_bump_returned";
}

/// The confirmed ejection a fix opens for.
#[derive(Debug, Clone)]
pub struct Ejection {
    pub kind: EjectionKind,
    pub landed_sha: String,
    pub original_head: String,
    pub incident_ref: Option<String>,
    pub diagnostics: String,
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

/// The entry and the database that owns it.
pub async fn locate_entry(
    orch: &Orchestrator,
    entry_id: &str,
) -> Result<(Arc<LocalDb>, QueueEntry), String> {
    for db in orch.db.all_dbs().await {
        if let Ok(Some(entry)) = store::get_entry(&db, entry_id).await {
            return Ok((db, entry));
        }
    }
    Err(format!("merge queue entry {entry_id} is in no database"))
}

/// The repair budget: the queue breaker's window, 30 minutes by default.
async fn budget_ms(orch: &Orchestrator, project_id: &str) -> i64 {
    super::driver::config_at_tip(orch, project_id)
        .await
        .ok()
        .and_then(|config| config.queue.breaker.window.seconds().ok())
        .map_or(1_800_000, |seconds| seconds as i64 * 1000)
}

/// Open the fix a confirmed ejection of `entry_id` owes, and launch it.
/// Idempotent on the entry: a replayed ejection relaunches nothing that
/// exists and briefs nobody twice.
pub async fn open(orch: &Orchestrator, entry_id: &str, ejection: Ejection) -> Result<(), String> {
    let (db, entry) = locate_entry(orch, entry_id).await?;
    if entry.state != EntryState::Ejected {
        log::info!(
            "merge queue: entry {entry_id} is {}, not ejected; no fix opens",
            entry.state.as_str()
        );
        return Ok(());
    }
    if entry
        .precondition
        .as_ref()
        .is_some_and(|precondition| precondition.kind == EntryPrecondition::PinBump)
    {
        let incident_ref = ejection
            .incident_ref
            .as_deref()
            .or(entry.incident_ref.as_deref());
        return notify_filer(
            orch,
            &db,
            &entry,
            &Notice {
                branch_frozen: false,
                reason: reason::PIN_BUMP_RETURNED,
                history: &[],
                incident_ref,
                fix: None,
                ejection: Some(&ejection),
            },
            &notice_key(&entry.id),
        )
        .await;
    }
    let opened_at_ms = now_ms();
    let new = NewFix {
        entry_id: entry.id.clone(),
        project_id: entry.project_id.clone(),
        issue_id: entry.issue_id.clone(),
        incident_ref: ejection.incident_ref.clone().or(entry.incident_ref.clone()),
        ejection: ejection.kind.as_str().to_string(),
        landed_sha: ejection.landed_sha,
        original_head: ejection.original_head,
        diagnostics: ejection.diagnostics,
        fix_round: entry.fix_round,
        execution_id: cairn_common::ids::mint_child(&entry.issue_id),
        opened_at_ms,
        deadline_ms: opened_at_ms + budget_ms(orch, &entry.project_id).await,
    };
    let fix = match fixes::open(&db, &new)
        .await
        .map_err(|error| format!("open the fix of {entry_id}: {error}"))?
    {
        Opened::Inserted(fix) => fix,
        Opened::Existing(fix) if fix.state == FixState::Open => fix,
        Opened::Existing(_) => return Ok(()),
        Opened::AttemptReplaced => {
            log::info!(
                "merge queue: entry {entry_id} was checked in by a replaced attempt; no fix opens"
            );
            return Ok(());
        }
        Opened::IssueBusy(other) => {
            log::info!(
                "merge queue: entry {entry_id}'s issue already has fix {} open; no second fix",
                other.entry_id
            );
            return Ok(());
        }
    };
    launch(orch, &db, &entry.branch, &fix).await
}

async fn execution_status(db: &LocalDb, execution_id: &str) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT status FROM executions WHERE id = ?1",
        (execution_id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Launch the fix's execution if it does not exist yet, then brief its
/// builder. Both steps are idempotent, so a crash between the row and the
/// launch is finished by the next [`sweep`].
async fn launch(
    orch: &Orchestrator,
    db: &LocalDb,
    branch: &str,
    fix: &QueueFix,
) -> Result<(), String> {
    if execution_status(db, &fix.execution_id).await?.is_none() {
        crate::execution::recipe::start_queue_fix_execution(
            orch,
            fix.execution_id.clone(),
            &fix.issue_id,
            &fix.project_id,
            branch.to_string(),
            None,
        )
        .await
        .map_err(|error| format!("launch the queue fix of {}: {error}", fix.entry_id))?;
    }
    brief(orch, db, branch, fix).await
}

/// The repair's own prompt: what was ejected, where, why, and by when. Sent
/// to the builder once, keyed by the ejected entry.
fn brief_text(branch: &str, fix: &QueueFix) -> String {
    let deadline = cairn_platform::clock::stamp_millis(fix.deadline_ms)
        .unwrap_or_else(|| format!("{} ms", fix.deadline_ms));
    let what = match fix.ejection.as_str() {
        "merge_conflict" => "its changes conflict with what landed before it",
        "base_moved" => "the base moved off the commit its evidence was verified on",
        _ => "a check failed on it together with what landed before it, and passes without it",
    };
    format!(
        "Merge-queue repair, round {round}. The queue ejected `{branch}` at `{head}`: {what}.\n\n\
         - Ejection: {kind}\n\
         - Judged on base (`landed_sha`): `{landed}`\n\
         - Checked-in head: `{head}`\n\
         - Incident: {incident}\n\
         - Diagnostics: {diagnostics}\n\
         - Deadline: {deadline}\n\n\
         Bring the branch onto `{landed}` and repair only this. If the repair would weaken \
         an assertion or change what the change is for, write `cairn:~/queue-fix-result` with \
         `outcome: \"declined\"` and stop.",
        round = fix.fix_round + 1,
        head = short(&fix.original_head),
        kind = fix.ejection,
        landed = short(&fix.landed_sha),
        incident = fix.incident_ref.as_deref().unwrap_or("none"),
        diagnostics = if fix.diagnostics.is_empty() {
            "none recorded"
        } else {
            &fix.diagnostics
        },
    )
}

async fn brief(
    orch: &Orchestrator,
    db: &LocalDb,
    branch: &str,
    fix: &QueueFix,
) -> Result<(), String> {
    let builder = db
        .query_opt_text(
            "SELECT id FROM jobs WHERE execution_id = ?1 AND parent_job_id IS NULL
               AND branch = ?2 ORDER BY created_at, rowid LIMIT 1",
            (fix.execution_id.clone(), branch.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some(builder) = builder else {
        // A held or not yet materialized launch; the next sweep briefs it.
        return Ok(());
    };
    let (orch, content, key) = (
        orch.clone(),
        brief_text(branch, fix),
        format!("merge-queue-fix-brief:{}", fix.entry_id),
    );
    tokio::task::spawn_blocking(move || {
        crate::messages::delivery::queue_system_direct_once_to_job(
            &orch,
            &builder,
            &content,
            DeliveryUrgency::Steer,
            &key,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

struct Notice<'a> {
    branch_frozen: bool,
    reason: &'a str,
    history: &'a [String],
    incident_ref: Option<&'a str>,
    fix: Option<&'a QueueFix>,
    ejection: Option<&'a Ejection>,
}

impl Notice<'_> {
    fn text(&self, issue_uri: &str, entry: &QueueEntry) -> String {
        let lead = if self.branch_frozen {
            format!("The merge queue needs your help with {issue_uri}")
        } else if self.fix.is_none() && self.ejection.is_some() {
            format!("The merge queue ejected {issue_uri} and returned it to you")
        } else {
            format!("The merge queue stopped repairing {issue_uri} and needs you")
        };
        let mut out = format!(
            "{lead}: {reason}.\n\n\
             - Entry: `{entry}` (`{branch}` at `{head}`, round {round})\n\
             - Incident: {incident}\n",
            reason = describe(self.reason),
            entry = entry.id,
            branch = entry.branch,
            head = short(&entry.head_sha),
            round = entry.fix_round,
            incident = self.incident_ref.unwrap_or("none"),
        );
        if let Some(fix) = self.fix {
            out.push_str(&format!(
                "- Ejected as {} on `{}`: {}\n- Repair: queue-fix execution `{}`, round {}\n",
                fix.ejection,
                short(&fix.landed_sha),
                if fix.diagnostics.is_empty() {
                    "no diagnostics recorded"
                } else {
                    &fix.diagnostics
                },
                fix.execution_id,
                fix.fix_round + 1,
            ));
        } else if let Some(ejection) = self.ejection {
            out.push_str(&format!(
                "- Ejected as {} on `{}` at head `{}`: {}\n",
                ejection.kind.as_str(),
                short(&ejection.landed_sha),
                short(&ejection.original_head),
                if ejection.diagnostics.is_empty() {
                    "no diagnostics recorded"
                } else {
                    &ejection.diagnostics
                },
            ));
        }
        for step in self.history {
            out.push_str(&format!("- {step}\n"));
        }
        out.push_str(self.next_steps());
        out
    }

    fn next_steps(&self) -> &'static str {
        if self.branch_frozen {
            "\nThe branch is still queued and frozen. To release it, use `action: \"withdraw\"` on \
             `create-pr` or `cairn:@/merge-queue`."
        } else if self.reason == reason::PIN_BUMP_RETURNED {
            "\nThe branch is no longer frozen. Bring it onto the base, re-request the pin and \
             contract verdicts at the new head, and merge again with precondition pinBump; or \
             close the PR if the bump should not land."
        } else {
            "\nThe branch is no longer frozen. Rework it and merge again, or withdraw: close \
             the PR if the change should not land."
        }
    }
}

fn describe(reason: &str) -> String {
    match reason {
        reason::BUDGET_EXCEEDED => "the repair ran past its time budget".into(),
        reason::DESIGN_INTENT => {
            "the repair would weaken an assertion or change the change's design intent, so \
             the repairer declined"
                .into()
        }
        reason::REVIEW_DECLINED => "the repair's one review round requested changes".into(),
        reason::FIX_FAILED => "the repair's execution failed or was cancelled".into(),
        reason::PIN_BUMP_RETURNED => {
            "a pin bump is not repaired by the queue; its exact-head evidence must be re-earned"
                .into()
        }
        other => other.to_string(),
    }
}

/// Tell the filer once, keyed by `key`. The filer is the issue's coordinating
/// job (its filing thread or parent node); an issue with none gets a comment.
async fn notify_filer(
    orch: &Orchestrator,
    db: &LocalDb,
    entry: &QueueEntry,
    notice: &Notice<'_>,
    key: &str,
) -> Result<(), String> {
    let issue =
        crate::orchestrator::attention::read_issue_for_attention(db, &entry.issue_id).await?;
    let issue_uri = issue.issue_uri();
    let content = notice.text(&issue_uri, entry);
    let filer =
        crate::orchestrator::wakes::coordinating_job_for_child_issue(db, &issue_uri).await?;
    let Some(filer) = filer else {
        let (issue_id, key) = (entry.issue_id.clone(), key.to_string());
        return db
            .write(move |conn| {
                let (issue_id, key, content) = (issue_id.clone(), key.clone(), content.clone());
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT 1 FROM comments WHERE id = ?1", (key.as_str(),))
                        .await?;
                    if rows.next().await?.is_some() {
                        return Ok(());
                    }
                    drop(rows);
                    cairn_core_base::issues::comments::insert_conn(
                        conn,
                        &key,
                        &issue_id,
                        &content,
                        "agent",
                        chrono::Utc::now().timestamp(),
                    )
                    .await
                    .map(drop)
                })
            })
            .await
            .map_err(|error| error.to_string());
    };
    let (orch, key) = (orch.clone(), key.to_string());
    tokio::task::spawn_blocking(move || {
        crate::messages::delivery::queue_system_direct_once_to_job(
            &orch,
            &filer,
            &content,
            DeliveryUrgency::Queue,
            &key,
        )
    })
    .await
    .map_err(|error| error.to_string())?
}

fn notice_key(entry_id: &str) -> String {
    format!("merge-queue-escalated:{entry_id}")
}

/// Cancel a repair's execution if it is still running.
async fn cancel_execution(orch: &Orchestrator, db: &LocalDb, fix: &QueueFix) {
    match execution_status(db, &fix.execution_id).await {
        Ok(Some(status)) if matches!(status.as_str(), "running" | "paused" | "held") => {}
        _ => return,
    }
    let label = format!("queue fix of merge queue entry {}", fix.entry_id);
    let actor = crate::execution::gates::cancellation::Actor {
        kind: "system".into(),
        id: Some("merge-queue".into()),
    };
    if let Err(error) = crate::execution::gates::cancellation::cancel(
        orch,
        db,
        &fix.execution_id,
        actor,
        &label,
        false,
    )
    .await
    {
        log::info!(
            "merge queue: cancelling the queue fix {} failed: {error}",
            fix.execution_id
        );
    }
}

/// Escalate an open fix the harness gives up on: settle it, cancel its
/// execution, and tell the filer once. A fix already settled changes nothing.
pub async fn escalate(
    orch: &Orchestrator,
    db: &LocalDb,
    fix: &QueueFix,
    why: &str,
) -> Result<(), String> {
    let Some(settled) = fixes::settle(db, &fix.entry_id, FixState::Escalated, Some(why), now_ms())
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    finish_escalation(orch, db, &settled, why, &[]).await
}

/// What an escalated fix owes after its row settled: its execution
/// cancelled and its filer told, after which the row records the notice. A
/// crash or failed delivery before that leaves the row untold, and the
/// [`sweep`] finishes it under the same once key.
async fn finish_escalation(
    orch: &Orchestrator,
    db: &LocalDb,
    fix: &QueueFix,
    why: &str,
    history: &[String],
) -> Result<(), String> {
    cancel_execution(orch, db, fix).await;
    let entry = store::get_entry(db, &fix.entry_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("merge queue entry {} vanished", fix.entry_id))?;
    notify_filer(
        orch,
        db,
        &entry,
        &Notice {
            branch_frozen: false,
            reason: why,
            history,
            incident_ref: fix.incident_ref.as_deref(),
            fix: Some(fix),
            ejection: None,
        },
        &notice_key(&fix.entry_id),
    )
    .await?;
    fixes::mark_notified(db, &fix.entry_id, now_ms())
        .await
        .map_err(|error| error.to_string())
}

/// The queue's own escalation of `entry_id`: any repair of its issue ends,
/// and the filer is told once. Keyed by the repair's ejected entry when one
/// was open, so a harness timeout racing this escalation tells the filer once.
pub async fn on_queue_escalation(
    orch: &Orchestrator,
    entry_id: &str,
    incident_ref: Option<&str>,
    why: &str,
    history: &[String],
    terminal: bool,
) -> Result<(), String> {
    let (db, entry) = locate_entry(orch, entry_id).await?;
    // Only this entry's own repair is this escalation's: a replay arriving
    // after the issue was reworked and ejected again never touches the newer
    // repair. The notice is keyed by this entry whatever happened, so a
    // replay, and the harness's own escalation of the same repair, tell the
    // filer once.
    let fix = if terminal {
        None
    } else {
        fixes::get(&db, entry_id)
            .await
            .map_err(|error| error.to_string())?
    };
    let owed = match fix {
        Some(fix) if fix.state == FixState::Open => fixes::settle(
            &db,
            entry_id,
            FixState::Escalated,
            Some(reason::QUEUE_ESCALATED),
            now_ms(),
        )
        .await
        .map_err(|error| error.to_string())?,
        Some(fix) if fix.state == FixState::Escalated && fix.notified_at_ms.is_none() => Some(fix),
        _ => None,
    };
    if let Some(fix) = owed {
        return finish_escalation(orch, &db, &fix, why, history).await;
    }
    let key = notice_key(entry_id);
    let key = if terminal {
        format!("{key}:terminal")
    } else {
        key
    };
    notify_filer(
        orch,
        &db,
        &entry,
        &Notice {
            branch_frozen: !terminal && entry.state == store::EntryState::Queued,
            reason: why,
            history,
            incident_ref,
            fix: None,
            ejection: None,
        },
        &key,
    )
    .await
}

/// A review verdict was recorded in `execution_id`. When that execution is an
/// open fix's repair, an approval re-checks the repaired head in and changes
/// requested escalates: the recipe's one round is spent.
pub async fn on_review_verdict(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    approved: bool,
) {
    let fix = match fixes::open_for_execution(db, execution_id).await {
        Ok(Some(fix)) => fix,
        Ok(None) => return,
        Err(error) => {
            log::info!("merge queue: the fix of execution {execution_id} is unreadable: {error}");
            return;
        }
    };
    let outcome = if approved {
        reenter(orch, db, &fix).await
    } else {
        escalate(orch, db, &fix, reason::REVIEW_DECLINED).await
    };
    if let Err(error) = outcome {
        log::warn!(
            "merge queue: settling the fix of {} after its review failed: {error}",
            fix.entry_id
        );
    }
}

/// Check the repaired head back in as the ejected entry's next round, under
/// the filer's standing authorization plus the repair's own approval, once
/// the same gates an agent's check-in takes hold: the queue is open and every
/// gate lane the queue does not run passed at the head. Until then nothing is
/// checked in or escalated; the [`sweep`] asks again each pass, and the
/// deadline bounds the wait.
async fn reenter(orch: &Orchestrator, db: &LocalDb, fix: &QueueFix) -> Result<(), String> {
    let ejected = store::get_entry(db, &fix.entry_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("merge queue entry {} vanished", fix.entry_id))?;
    let authorized = match ingress::authorize(orch, db, &fix.project_id, &fix.issue_id).await {
        Ok(authorized) if authorized.submission.head.execution_id == fix.execution_id => authorized,
        // The approval is not of the repair's own submission (yet).
        Ok(_) => return Ok(()),
        Err(why) => {
            log::debug!(
                "merge queue: the repair of {} is not approved yet: {why}",
                fix.entry_id
            );
            return Ok(());
        }
    };
    let Some(verdict) = authorized.approval().map(Approval::verdict_ref) else {
        return Ok(());
    };
    let open = match ingress::queue_open(orch, &fix.project_id).await {
        Ok(open) => open,
        Err(why) => {
            log::info!(
                "merge queue: the repair of {} waits to re-enter, the queue is closed: {why}",
                fix.entry_id
            );
            return Ok(());
        }
    };
    if let Err(why) = ingress::branch_gates_clear(orch, &authorized, &open.queue_lanes).await {
        log::info!(
            "merge queue: the repair of {} waits to re-enter on its gate checks: {why}",
            fix.entry_id
        );
        return Ok(());
    }
    let authorization = format!("{};reentry:{verdict}", ejected.authorization_ref);
    let reentry = ingress::Reentry { ejected };
    match ingress::check_in_authorized(orch, db, &authorized, authorization, Some(&reentry), None)
        .await
    {
        Ok(outcome) => {
            log::info!(
                "merge queue: the repair of {} re-entered as {}",
                fix.entry_id,
                outcome.entry_id()
            );
            cancel_execution(orch, db, fix).await;
            Ok(())
        }
        Err(refused) => {
            let why = format!("{}: {refused}", reason::REENTRY_REFUSED);
            escalate(orch, db, fix, &why).await
        }
    }
}

/// The repair's declared outcome, when its builder wrote one.
async fn declined(db: &LocalDb, execution_id: &str) -> Result<Option<String>, String> {
    let data = db
        .query_opt_text(
            "SELECT a.data FROM artifacts a JOIN jobs j ON j.id = a.job_id
              WHERE j.execution_id = ?1 AND a.artifact_type = 'queue-fix-result'
              ORDER BY a.created_at DESC, a.version DESC LIMIT 1",
            (execution_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(data
        .and_then(|data| serde_json::from_str::<serde_json::Value>(&data).ok())
        .filter(|data| data.get("outcome").and_then(|v| v.as_str()) == Some("declined"))
        .map(|data| {
            data.get("reason")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string()
        }))
}

/// One pass over every open fix: escalate a passed deadline, a declined
/// repair, and a failed or cancelled execution; launch and brief a repair a
/// crash left unlaunched. Run on the orchestrator's periodic lifecycle tick,
/// whose first pass is at boot.
pub async fn sweep(orch: &Orchestrator) {
    for db in orch.db.all_dbs().await {
        let open = match fixes::all_open(&db).await {
            Ok(open) => open,
            Err(error) => {
                log::debug!("merge queue: open fixes are unreadable: {error}");
                continue;
            }
        };
        match fixes::unnotified_escalations(&db).await {
            Ok(untold) => {
                for fix in untold {
                    let why = fix.reason.clone().unwrap_or_default();
                    if let Err(error) = finish_escalation(orch, &db, &fix, &why, &[]).await {
                        log::warn!(
                            "merge queue: the escalation of {} is still untold: {error}",
                            fix.entry_id
                        );
                    }
                }
            }
            Err(error) => log::debug!("merge queue: untold escalations are unreadable: {error}"),
        }
        for fix in open {
            if let Err(error) = sweep_fix(orch, &db, &fix, now_ms()).await {
                log::warn!(
                    "merge queue: the fix of {} was not swept: {error}",
                    fix.entry_id
                );
            }
        }
    }
}

/// One open fix's pass of the [`sweep`], as of `now_ms`.
pub async fn sweep_fix(
    orch: &Orchestrator,
    db: &LocalDb,
    fix: &QueueFix,
    now_ms: i64,
) -> Result<(), String> {
    if fix.deadline_ms <= now_ms {
        return escalate(orch, db, fix, reason::BUDGET_EXCEEDED).await;
    }
    if let Some(why) = declined(db, &fix.execution_id).await? {
        let why = if why.is_empty() {
            reason::DESIGN_INTENT.to_string()
        } else {
            format!("{}: {why}", reason::DESIGN_INTENT)
        };
        return escalate(orch, db, fix, &why).await;
    }
    match execution_status(db, &fix.execution_id).await?.as_deref() {
        Some("failed" | "cancelled") => escalate(orch, db, fix, reason::FIX_FAILED).await,
        Some(_) => {
            let entry = store::get_entry(db, &fix.entry_id)
                .await
                .map_err(|error| error.to_string())?;
            if let Some(entry) = entry {
                brief(orch, db, &entry.branch, fix).await?;
            }
            // An approval whose re-entry waited on its gates, or a delivery a
            // crash cut off, re-enters here.
            reenter(orch, db, fix).await
        }
        None => {
            let entry = store::get_entry(db, &fix.entry_id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("merge queue entry {} vanished", fix.entry_id))?;
            launch(orch, db, &entry.branch, fix).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escalation_instructions_distinguish_frozen_and_released_branches() {
        let mut notice = Notice {
            branch_frozen: true,
            reason: "unattributed",
            history: &[],
            incident_ref: None,
            fix: None,
            ejection: None,
        };
        let queued = notice.next_steps();
        assert!(queued.contains("still queued and frozen"));
        assert!(queued.contains(r#"action: "withdraw""#));
        assert!(queued.contains("`create-pr` or `cairn:@/merge-queue`"));
        assert!(!queued.contains("no longer frozen"));

        notice.branch_frozen = false;
        let terminal = notice.next_steps();
        assert!(terminal.contains("no longer frozen"));
        assert!(!terminal.contains("still queued"));
    }

    fn fix(diagnostics: &str) -> QueueFix {
        QueueFix {
            entry_id: "e1".into(),
            project_id: "p".into(),
            issue_id: "i".into(),
            incident_ref: Some("inc".into()),
            ejection: "code_failure".into(),
            landed_sha: "a".repeat(40),
            original_head: "b".repeat(40),
            diagnostics: diagnostics.into(),
            fix_round: 0,
            execution_id: "x".into(),
            opened_at_ms: 0,
            deadline_ms: 1_800_000,
            state: FixState::Open,
            reentry_entry_id: None,
            reason: None,
            settled_at_ms: None,
            notified_at_ms: None,
        }
    }

    #[tokio::test]
    async fn repair_uses_the_core_preset_on_the_adopted_branch_and_can_decline_without_publishing()
    {
        use crate::execution::recipe::{snapshot_for_launch, start_queue_fix_execution};
        use cairn_config::library::{test_support, LibraryKind};

        let env = crate::execution::gates::sweep::testing::env("repair-contract.db").await;
        let config = &env.orch.config_dir;
        test_support::install_pack_lock(config, "core", &[]);
        test_support::write_item(
            &test_support::pack_root(config, "core"),
            LibraryKind::Recipe,
            "queue-fix",
            include_str!("../../../../../packs/core/recipes/queue-fix.yaml"),
        );
        std::fs::write(
            config.join("agents/queue-fix.md"),
            include_str!("../../../../../packs/core/agents/queue-fix.md"),
        )
        .unwrap();
        assert!(snapshot_for_launch(&env.orch, "p", "queue-fix")
            .await
            .is_err());
        test_support::write_item(
            config,
            LibraryKind::Recipe,
            "queue-fix",
            "cairnVersion: 1\nname: Shadow\nexecution: {deliver: none}",
        );
        start_queue_fix_execution(
            &env.orch,
            "repair".into(),
            "i2",
            "p",
            "agent/checked-in".into(),
            None,
        )
        .await
        .expect("internal launch resolves directly from core");

        let snapshot =
            cairn_workflow::advancement::load_execution_snapshot(env.db.clone(), "repair").unwrap();
        assert_eq!(snapshot.recipe.name, "Queue fix");
        assert_eq!(snapshot.adopted_branch.as_deref(), Some("agent/checked-in"));
        let reviewed = snapshot
            .recipe
            .nodes
            .iter()
            .find_map(|node| {
                node.agent_config
                    .as_ref()
                    .filter(|config| config.agent_config_id.as_deref() == Some("pr-review"))
            })
            .expect("repair requires independent review");
        assert_eq!(reviewed.rounds, Some(1));
        let builder = env.db.query_opt_text(
            "SELECT id FROM jobs WHERE execution_id = 'repair' AND branch = 'agent/checked-in' AND agent_config_id = 'queue-fix'",
            (),
        )
        .await
        .unwrap()
        .expect("the repair works the ejected branch");
        assert!(declined(&env.db, "repair").await.unwrap().is_none());
        cairn_core_artifact_decline(&env.orch, &builder).await;
        assert_eq!(
            declined(&env.db, "repair").await.unwrap().as_deref(),
            Some("would weaken an assertion")
        );
        assert!(env
            .db
            .query_opt_text(
                "SELECT id FROM merge_requests WHERE job_id = ?1",
                (builder,),
            )
            .await
            .unwrap()
            .is_none());
    }

    async fn cairn_core_artifact_decline(orch: &Orchestrator, builder: &str) {
        crate::artifacts::writes::store_artifact(
            orch,
            builder,
            "queue-fix-result",
            "queue-fix-result",
            r#"{"outcome":"declined","reason":"would weaken an assertion"}"#.into(),
            true,
            false,
            Some(builder),
        )
        .await
        .unwrap();
    }

    #[test]
    fn the_brief_names_the_ejection_base_head_and_the_way_to_decline() {
        let text = brief_text("agent/x", &fix("rust-tests on linux: Deterministic"));
        for needle in [
            "round 1",
            "`agent/x`",
            "aaaaaaaaaaaa",
            "bbbbbbbbbbbb",
            "rust-tests on linux",
            "inc",
            "queue-fix-result",
        ] {
            assert!(text.contains(needle), "{needle}: {text}");
        }
    }
}
