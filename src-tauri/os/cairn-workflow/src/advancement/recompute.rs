//! Job-status recompute: the single writer of `job.status`.
//!
//! Job status is a projection (see [`crate::transitions::projection`]). This
//! module gathers the facts a job's status derives from and writes the derived
//! value as a cache, exactly as execution/issue status are recomputed beneath it.
//!
//! - [`recompute_job_status_conn`] gathers facts for one job and derives its
//!   status without writing. Standalone jobs derive directly from live turns
//!   and runs; execution-attached jobs additionally derive from DAG facts.
//! - [`recompute_execution_jobs_conn`] sweeps every job in an execution in
//!   topological order, writes the changed caches, recomputes execution + issue
//!   status, and returns the diffs.
//! - [`recompute_execution_jobs`] runs the sweep in a write transaction and
//!   emits the follow-on effects (lifecycle messages, wakes, JobEnded, DAG
//!   advancement) keyed by each derived edge. This is the single entry
//!   point every former decider now calls.

use super::*;
use crate::models::{RecipeNode, RecipeNodeType, TurnState};
use crate::transitions::outcome::{recompute_execution_status_conn, recompute_issue_status_conn};
use crate::transitions::projection::{
    blocked_on_missing_output, derive_job_status, settle_for_terminal_issue, CheckpointGate,
    JobFacts, Resolution,
};
use cairn_db::storage::StatementCache;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::LazyLock;

/// Why a job's cached status moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeCause {
    /// The job's own facts moved: a turn ended, an artifact landed, an upstream
    /// settled. These edges drive lifecycle messages, wakes, `JobEnded`, review
    /// re-evaluation, and DAG advancement.
    Derived,
    /// This unstarted node cannot run because a required dependency failed.
    /// Its status is real, but it is not another independent failure event.
    InheritedFailure,
    /// The job's issue is merged or closed, and the job settled to the outcome
    /// it had already recorded (see [`settle_for_terminal_issue`]). Nothing new
    /// happened to the work, so the change is published as a db-change only:
    /// announcing it would replay completions on long-finished issues, and
    /// advancing a resolved issue's DAG would launch work nobody can use.
    IssueResolved,
    /// A boot repair settled a projection that a defective release left stale.
    /// The work ended long ago, so the change is published as a db-change only:
    /// announcing it would replay a completion nobody is waiting on, and
    /// advancing on it would launch work the repair was never asked to start.
    Repaired,
}

/// A job whose derived status differs from its cached status.
#[derive(Debug, Clone)]
pub struct JobStatusChange {
    pub job_id: String,
    pub from: JobStatus,
    pub to: JobStatus,
    pub issue_id: Option<String>,
    pub project_id: String,
    pub parent_job_id: Option<String>,
    /// Carried so the scoped `jobs` db-change can invalidate the parent batch's
    /// child-job query (`["child-jobs", parentToolUseId]`) without a cache scan.
    pub parent_tool_use_id: Option<String>,
    /// When `to == Blocked` because the node ended its turn without its declared
    /// output, a human-readable reason naming the missing artifact. None for
    /// other Blocked causes (approval gate) and for non-Blocked changes.
    pub blocked_reason: Option<String>,
    /// What moved the status. Only [`ChangeCause::Derived`] changes carry
    /// follow-on effects beyond the db-change.
    pub cause: ChangeCause,
}

// A retained live run is not work after its own latest turn was stopped.
// A newly admitted run still witnesses the resume gap, and a newer live turn
// supplies liveness independently through TurnFacts::live.
async fn has_active_run(cache: &StatementCache<'_>, job_id: &str) -> DbResult<bool> {
    static SQL: LazyLock<String> = LazyLock::new(|| {
        format!(
            "SELECT 1 FROM runs r
             WHERE r.job_id = ?1 AND r.status IN ('starting', 'live')
               AND NOT (
                 r.status = 'live' AND EXISTS (
                   SELECT 1 FROM turns t
                   WHERE t.id = (
                     SELECT latest.id FROM turns latest
                     WHERE latest.job_id = ?1
                       AND NOT {UNSERVED_LAUNCH}
                     ORDER BY latest.created_at DESC, latest.sequence DESC LIMIT 1
                   )
                     AND t.run_id = r.id
                     AND t.state IN ('interrupted', 'cancelled')
                     AND t.end_reason = 'user_stop'
                 )
               )
             LIMIT 1"
        )
    });
    Ok(cache.first(&SQL, (job_id,)).await?.is_some())
}

/// A committing call can record a batch while it still owns inline delivery.
pub const INLINE_CAPTURE: &str = "its committing call is still waiting inline";

async fn has_live_detached_batch(cache: &StatementCache<'_>, job_id: &str) -> DbResult<bool> {
    Ok(cache
        .first(
            "SELECT 1 FROM run_batch_detached
             WHERE job_id = ?1 AND state IN ('parked', 'running') AND reason <> ?2
             LIMIT 1",
            (job_id, INLINE_CAPTURE),
        )
        .await?
        .is_some())
}

async fn job_work_live(
    cache: &StatementCache<'_>,
    job_id: &str,
    turn: &TurnFacts,
) -> DbResult<bool> {
    Ok(turn.work_live(has_active_run(cache, job_id).await?)
        || has_live_detached_batch(cache, job_id).await?)
}

impl JobStatusChange {
    fn for_sweep_job(
        job: &SweepJob,
        from: JobStatus,
        to: JobStatus,
        cause: ChangeCause,
        blocked_reason: Option<String>,
    ) -> Self {
        JobStatusChange {
            job_id: job.id.clone(),
            from,
            to,
            issue_id: job.issue_id.clone(),
            project_id: job.project_id.clone(),
            parent_job_id: job.parent_job_id.clone(),
            parent_tool_use_id: job.parent_tool_use_id.clone(),
            blocked_reason,
            cause,
        }
    }

    /// Whether this change carries effects beyond its db-change: lifecycle
    /// messages, wakes, `JobEnded`, review re-evaluation, and DAG advancement.
    /// A settlement onto a resolved issue never does.
    pub fn is_announced(&self) -> bool {
        self.cause == ChangeCause::Derived
    }

    /// How a parent parked on this job should hear of it, when this change
    /// settles a child terminally. A settlement onto a resolved issue wakes
    /// nobody: the parent's issue is settling in the same sweep.
    pub fn parent_resume(&self) -> Option<crate::runtime::ParentResume> {
        self.parent_job_id.as_ref()?;
        if !self.to.is_terminal() {
            return None;
        }
        match self.cause {
            ChangeCause::Derived | ChangeCause::InheritedFailure => {
                Some(crate::runtime::ParentResume::Live)
            }
            ChangeCause::Repaired => Some(crate::runtime::ParentResume::Repair),
            ChangeCause::IssueResolved => None,
        }
    }

    /// JobEnded fires for a top-level job reaching a terminal status.
    /// Delegated children stay silent because they have a parent job.
    pub fn fires_job_ended(&self) -> bool {
        matches!(self.to, JobStatus::Complete | JobStatus::Failed) && self.parent_job_id.is_none()
    }

    /// Missing required output is an internal Blocked gate, not a user-facing
    /// lifecycle event. Other Blocked causes (approval/checkpoint gates) still
    /// emit the normal blocked message.
    ///
    /// The missing-output cause is surfaced passively instead, read from the
    /// same rule ([`blocked_on_missing_output`]) by `execution::missing_output`
    /// in cairn-core for the census, the notification center and the node
    /// summary. It is never sent as a message.
    pub fn emits_blocked_lifecycle_message(&self) -> bool {
        self.to == JobStatus::Blocked && self.blocked_reason.is_none()
    }

    /// Whether this transition is one after which the issue may have gone
    /// quiescent, and so should re-evaluate the parent's review wake
    /// (CAIRN-2483). Every status this sweep can DERIVE in which a job has
    /// stopped working qualifies; `Running` and `Pending` do not.
    ///
    /// `Blocked` is a full member of that set, not an afterthought (CAIRN-3347).
    /// It is the status of a job parked at a confirmation gate — an agent that
    /// wrote its declared artifact under a `User` confirm policy derives Blocked
    /// rather than Complete — and a child stopping to ask for judgment is the
    /// single most review-worthy thing it can do. `issue_settled` already counts
    /// a blocked job as settled, so excluding it here contradicted the gate the
    /// evaluator itself applies.
    ///
    /// `Cancelled` is a stopped status too, and is absent on purpose. Its derived
    /// edges are settlements — of a job onto a merged or closed issue
    /// ([`ChangeCause::IssueResolved`]) or of stranded work by a boot repair
    /// ([`ChangeCause::Repaired`]) — and those changes are never announced (see
    /// [`Self::is_announced`]): nothing new happened to the work. Archiving, the other way to Cancelled, is
    /// an explicit sticky override written by `cancel_job_conn`, and the sweep
    /// skips cancelled jobs before deriving anything.
    ///
    /// Archival is therefore covered elsewhere, and only partly: the startup
    /// re-arm's candidate query filters stored status and so recovers archived
    /// work at restart, but there is no live edge at the moment of archival.
    /// Cancelling a `pending` DAG-ready job (the one state holding an issue
    /// unsettled) can settle an issue with reviewable output and evaluate
    /// nothing until the next status change — tracked in CAIRN-3349.
    pub fn settles_for_review(&self) -> bool {
        matches!(
            self.to,
            JobStatus::Complete | JobStatus::Failed | JobStatus::Idle | JobStatus::Blocked
        )
    }
}

struct SweepJob {
    id: String,
    recipe_node_id: Option<String>,
    parent_job_id: Option<String>,
    status: JobStatus,
    issue_id: Option<String>,
    project_id: String,
    parent_tool_use_id: Option<String>,
    /// Whether this is a thread's session job (see [`thread_session_sql`]).
    thread_session: bool,
}

/// SQL for "this row is a thread's session job", over a `jobs j` alias.
///
/// A thread's session is the one job whose status is liveness-only: it is a
/// standing conversation, not work that completes. Tasks the thread spawns carry
/// its `thread_id` too, but they are ordinary jobs and complete like any other,
/// so ownership alone must not select this projection. The shape is
/// [`cairn_db::lineage::SESSION_JOB_SHAPE`], the canonical session identity; the
/// `CASE` folds its NULL (`uri_segment IS NULL`) into a plain 0.
fn thread_session_sql() -> String {
    format!(
        "CASE WHEN j.thread_id IS NOT NULL AND {} THEN 1 ELSE 0 END",
        cairn_db::lineage::SESSION_JOB_SHAPE
    )
}

/// The checkpoint gate for a node. A standalone checkpoint node runs a command
/// gate; every other node's gate is its terminal (`context-out`) target's confirm
/// policy — `User` blocks once the turn completes until the artifact is confirmed,
/// `Auto` (or no contract) never blocks. The PR auto-confirm override (CAIRN-1219)
/// is already baked into the resolver: a `pr` target forces `Auto`, so a
/// PR-feeding node resolves to `None` here.
fn gate_for(
    node: Option<&RecipeNode>,
    confirm_policy: Option<crate::models::ConfirmPolicy>,
) -> CheckpointGate {
    match node {
        Some(n) if n.node_type == RecipeNodeType::Checkpoint => CheckpointGate::Command,
        _ => match confirm_policy {
            Some(crate::models::ConfirmPolicy::User) => CheckpointGate::ConfirmGate,
            _ => CheckpointGate::None,
        },
    }
}

/// The turn truths a job's status derives from, read from the `turns` table in
/// a single query so every answer comes from one snapshot. Confirmation is
/// decoupled from run state: it keys off the unconfirmed artifact, not the job
/// status. CAIRN-1576.
#[derive(Debug, Clone, Default)]
pub struct TurnFacts {
    /// State of the job's work head (its pointer, past launches refused before
    /// any process received them), or `None` when it has none.
    /// Every liveness question is asked of this one state rather than of a
    /// pre-reduced flag, so the questions below can never disagree about which
    /// turn they are describing.
    pub work_state: Option<TurnState>,
    /// State of the latest work turn that reached an outcome (`Complete` or
    /// `Failed`), skipping later interrupted, cancelled, or yielded turns.
    ///
    /// Only a resolved issue reads this. A builder that completed and wrote its
    /// `create-pr`, then had a post-merge launch refused, carries a later
    /// cancelled turn; its recorded outcome is still the completion, and the
    /// settlement must say Complete rather than Cancelled.
    pub outcome_state: Option<TurnState>,
    /// End reason of the latest work turn (the turn `work_state` describes).
    pub work_end_reason: Option<crate::models::TurnEndReason>,
    /// When the latest work turn (the turn `work_state` describes) ended, or
    /// last moved if it never recorded an end. For a job blocked on a missing
    /// output this is the moment the turn that owed it stopped.
    pub work_ended_at: Option<i64>,
    /// The latest work turn was cut off by the watchdog's exact interrupt,
    /// and the recovery that sent it still holds its claim on that turn
    /// ([`WatchdogCut::Held`]).
    pub awaiting_watchdog_recovery: bool,
    /// The latest work turn was cut off by the watchdog's exact interrupt,
    /// and its recovery's claim was handed to the restart resume because the
    /// runner that held it restarted ([`WatchdogCut::HandedToRestartResume`]).
    /// The turn then reads as a restart cut: neither settled nor truncated, so
    /// a node rests Pending and a thread session Idle until the resume
    /// continues it.
    pub restart_resume_owed: bool,
}

impl TurnFacts {
    /// Whether the latest work turn was cut off mid-work by the watchdog or
    /// the provider rather than by an operator
    /// ([`crate::models::TurnEndReason::truncates_work`]).
    pub fn work_truncated(&self) -> bool {
        !self.restart_resume_owed
            && self.work_state == Some(TurnState::Interrupted)
            && self
                .work_end_reason
                .as_ref()
                .is_some_and(crate::models::TurnEndReason::truncates_work)
    }

    /// Whether the latest work turn is live (Running/Pending/Yielded). Host
    /// waits (Yielded) read live, so a job waiting on one stays Running.
    ///
    /// So does a turn the watchdog's interrupt cut off while its recovery
    /// still holds the claim on it, whether or not its run is still up. That
    /// recovery decides what follows: it continues the job in a successor
    /// turn, whose own end settles the job, or it releases the claim and
    /// recomputes the job then. A claim whose runner restarted is handed to
    /// the restart resume at boot instead, and the turn then reads as a
    /// restart cut (`restart_resume_owed`), not as live. Until it decides,
    /// no recompute may read the cut turn as the end of the job's work: the
    /// session reader's turn-end runs concurrently with the recovery, and one
    /// that won the race used to complete a node whose output was already
    /// written (advancing its DAG), or rest a session idle, on a turn cut off
    /// mid-work.
    pub fn live(&self) -> bool {
        matches!(
            self.work_state,
            Some(TurnState::Running | TurnState::Pending | TurnState::Yielded)
        ) || self.awaiting_watchdog_recovery
    }

    /// Whether the latest work turn ended in an authoritative outcome — the
    /// two states after which nothing is owed until something new starts.
    /// `Yielded` is live work, and `Interrupted`/`Cancelled` are user-initiated
    /// pauses that leave the job resumable, so neither settles it (deliberately
    /// narrower than `TurnState::is_terminal`). A turn the watchdog or the
    /// provider cut off settles it as the completion it used to be recorded
    /// as: otherwise a warm process would pin the job Running over it, and a
    /// task owing its `return` would never be asked for it. A watchdog cut
    /// handed to the restart resume is owed a continuation, so it does not.
    fn latest_turn_settled(&self) -> bool {
        if self.restart_resume_owed {
            return false;
        }
        matches!(
            self.work_state,
            Some(TurnState::Complete | TurnState::Failed)
        ) || (self.work_state == Some(TurnState::Interrupted)
            && self
                .work_end_reason
                .as_ref()
                .is_some_and(crate::models::TurnEndReason::truncates_work))
    }

    /// Whether the job has work in flight, given whether a run row is
    /// `starting`/`live`.
    ///
    /// An active run is **session availability, not work**. A provider process
    /// stays warm past a terminal artifact handoff on purpose — the session is
    /// held open for a reply — so a warm run must never stand in for a turn that
    /// already reached its outcome. Letting it pins an artifact producer Running
    /// forever and the DAG never advances past a confirmed Plan or create-PR
    /// (CAIRN-4742).
    ///
    /// It therefore supplies liveness only where there is no outcome to mask:
    /// the real start/resume gap, where a run is admitted before its turn row
    /// exists, or resumes past an interrupted/cancelled turn.
    pub fn work_live(&self, active_run: bool) -> bool {
        self.live() || (active_run && !self.latest_turn_settled())
    }
}

/// A turn a launch created and then cancelled before any process received it
/// (`end_reason = 'launch_refused'`). Nothing ran in it, so it is an audit row,
/// not the job's latest work: reading it as a cancelled work turn turned a
/// refused resume of a Blocked or Complete node into a DAG-ready Pending one,
/// which advancement claimed and cold-started (cairn/5387).
const UNSERVED_LAUNCH: &str =
    "(state = 'cancelled' AND COALESCE(end_reason, '') = 'launch_refused')";

/// The job's latest authoritative outcome (0) and whether a provider hold owns
/// its current turn (1). The work turn is read separately, from the job's own
/// pointer ([`cairn_db::job_head::work_head_turn_conn`]).
const TURN_FACTS_SQL: &str = "SELECT o.state,
           EXISTS (
             SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id AND t.job_id=j.id
             WHERE j.id=?1 AND t.state='yielded' AND t.yield_reason='provider_limit'
           )
         FROM (SELECT 1) AS anchor
         LEFT JOIN (
           SELECT state FROM turns
           WHERE job_id = ?1 AND state IN ('complete', 'failed')
           ORDER BY created_at DESC, sequence DESC LIMIT 1
         ) AS o ON 1 = 1";

pub async fn turn_facts(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<TurnFacts> {
    turn_facts_with(&StatementCache::new(conn), job_id).await
}

/// [`turn_facts`], reading through statements prepared once for a pass over
/// many jobs.
pub(super) async fn turn_facts_with(
    cache: &StatementCache<'_>,
    job_id: &str,
) -> DbResult<TurnFacts> {
    let Some(row) = cache.first(TURN_FACTS_SQL, (job_id,)).await? else {
        return Ok(TurnFacts::default());
    };
    let outcome = row.opt_text(0)?;
    let provider_held = row.i64(1)? != 0;
    let work = cairn_db::job_head::work_head_turn(cache, job_id).await?;
    let watchdog_cut = work.as_ref().is_some_and(|head| {
        head.state.parse::<TurnState>().ok() == Some(TurnState::Interrupted)
            && head
                .end_reason
                .as_deref()
                .and_then(|reason| reason.parse().ok())
                == Some(crate::models::TurnEndReason::WatchdogRecovery)
    });
    let cut = match work.as_ref() {
        Some(head) if watchdog_cut && !provider_held => watchdog_cut_of(cache, &head.id).await?,
        _ => WatchdogCut::Released,
    };
    Ok(turn_facts_from(work, outcome, provider_held, cut))
}

/// Who decides what follows a turn the watchdog's exact interrupt cut off,
/// read from the turn's lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchdogCut {
    /// A recovery holds its claim on the turn (`recovery_claimed`).
    Held,
    /// The claim's runner restarted, and boot handed the cut to the restart
    /// resume (`cairn_db::watchdog_handover`).
    HandedToRestartResume,
    /// The recovery decided and released its claim, or there is none.
    Released,
}

/// The [`WatchdogCut`] of Cairn turn `turn_id`, the job's watchdog-cut work
/// head.
///
/// Matched on the turn's run and session, not on the turn the lease names: a
/// Claude or Antigravity lease names Cairn's turn, a Codex lease the
/// provider's own, and every provider's job is continued by the recovery's
/// successor turn. The only caller asks about a head the watchdog cut, so the
/// claim on its run and session is the recovery that cut it; a newer turn
/// there would be the head instead.
///
/// Whatever the run does meanwhile: a run that exits while the claim is held
/// (a process that dies, or a runner restart) must not let its finalize
/// settle the job before the recovery decides, which may be to resume the
/// session in a new process. Every claim taken during this runner's boot is
/// released by a recovery (`recover_provider_watchdog` in cairn-core), whose
/// every exit recomputes the job, and a claim left by a recovery that died is
/// taken again by the periodic watchdog reconciler once it is 300 seconds old.
/// A claim taken before this runner booted is handed to the restart resume at
/// boot instead, and the boot's re-derivation reads it here.
async fn watchdog_cut_of(cache: &StatementCache<'_>, turn_id: &str) -> DbResult<WatchdogCut> {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT EXISTS (SELECT 1 FROM codex_watchdog_leases w
                             WHERE w.run_id = t.run_id AND w.session_id = t.session_id
                               AND w.state = 'recovery_claimed'),
                    {}
               FROM turns t WHERE t.id = ?1",
            cairn_db::watchdog_handover::handed_over_cut_sql("t")
        )
    });
    let Some(row) = cache.first(&SQL, (turn_id,)).await? else {
        return Ok(WatchdogCut::Released);
    };
    Ok(if row.i64(0)? != 0 {
        WatchdogCut::Held
    } else if row.i64(1)? != 0 {
        WatchdogCut::HandedToRestartResume
    } else {
        WatchdogCut::Released
    })
}

fn turn_facts_from(
    work: Option<cairn_db::job_head::WorkHead>,
    outcome: Option<String>,
    provider_held: bool,
    cut: WatchdogCut,
) -> TurnFacts {
    let state = |raw: Option<String>| raw.and_then(|s| s.parse::<TurnState>().ok());
    // A provider hold owns the job's head explicitly. Whatever turn rows came
    // after it, the held head is the live work.
    let work_state = if provider_held {
        Some(TurnState::Yielded)
    } else {
        state(work.as_ref().map(|head| head.state.clone()))
    };
    let work_end_reason = if provider_held {
        None
    } else {
        work.as_ref()
            .and_then(|head| head.end_reason.as_deref())
            .and_then(|reason| reason.parse().ok())
    };
    TurnFacts {
        work_state,
        outcome_state: state(outcome),
        work_end_reason,
        work_ended_at: work.and_then(|head| head.ended),
        awaiting_watchdog_recovery: cut == WatchdogCut::Held,
        restart_resume_owed: cut == WatchdogCut::HandedToRestartResume,
    }
}

/// Stored status of the latest run for a job (newest by `created_at`, `rowid`),
/// or `None` when no run exists yet. The turn-less completion path for an
/// ephemeral call derives from this (a call establishes no DB turn).
async fn latest_run_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT status FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (job_id,),
        )
        .await?;
    rows.next().await?.map(|r| r.text(0)).transpose()
}

/// Terminal stored run statuses (the process has exited). Mirrors
/// `RunStatus::is_terminal` plus the legacy stored spellings.
fn is_terminal_run_status_str(status: &str) -> bool {
    matches!(
        status,
        "exited" | "crashed" | "complete" | "completed" | "failed"
    )
}

/// The job's required output artifact as one fact: `None` when the job has
/// produced no such artifact, `Some(confirmed)` when it has.
///
/// Presence and confirmation are the same row's two truths, so they are read
/// together: a separate presence probe could answer from a different snapshot
/// than the confirm flag it is paired with. Keeping "absent" distinct from
/// "present but awaiting confirmation" is what the `Option` carries — a bare
/// `confirmed` bool conflates the two.
///
/// When the output contract names an artifact, only that name counts: a stray
/// checkpoint artifact for the same job must not satisfy the gate, and a
/// `context-self` living doc writing under its own name must never resolve the
/// terminal one. The agent writes to `cairn:~/<name>`, stored as the artifact's
/// `output_name` (see `store_artifact`), so `output_name` is the contract's
/// `artifact_name`. Falls back to the job-scoped latest only when the contract
/// is unnamed (a command checkpoint, whose seeded artifact has a NULL
/// `output_name`).
async fn artifact_fact(
    cache: &StatementCache<'_>,
    job_id: &str,
    required_name: Option<&str>,
) -> DbResult<Option<bool>> {
    let row = match required_name {
        Some(name) => {
            cache
                .first(
                    "SELECT confirmed FROM artifacts WHERE job_id = ?1 AND output_name = ?2 ORDER BY version DESC LIMIT 1",
                    params![job_id, name],
                )
                .await?
        }
        None => {
            cache
                .first(
                    "SELECT confirmed FROM artifacts WHERE job_id = ?1 ORDER BY version DESC LIMIT 1",
                    (job_id,),
                )
                .await?
        }
    };
    Ok(row.map(|r| r.i64(0)).transpose()?.map(|v| v != 0))
}

/// Whether the job was given up on for its missing output
/// (`jobs.return_abandoned_at`): re-prompted once, it ended a later work turn
/// that had seen the re-prompt without producing the output either.
async fn output_abandoned_fact(cache: &StatementCache<'_>, job_id: &str) -> DbResult<bool> {
    Ok(
        match cache
            .first(
                "SELECT return_abandoned_at IS NOT NULL FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?
        {
            Some(row) => row.i64(0)? != 0,
            None => false,
        },
    )
}

/// Record a job's failure as a turn fact so the projection derives `Failed`.
///
/// Failure is a *turn* truth, not a job-status truth (the two-axis split). If the
/// latest turn is still live it is failed in place; if it is already terminal
/// (or absent), a synthetic terminal `failed` turn is appended so the projection
/// reads `turn_failed`. Used by `mark_job_failed` and the no-recovery checkpoint
/// rejection path — cases where the job has no recovery edge and must go terminal.
pub async fn force_fail_job_turn_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    let latest = {
        let mut rows = conn
            .query(
                "SELECT id, state, session_id, sequence
                 FROM turns WHERE job_id = ?1 ORDER BY created_at DESC, sequence DESC LIMIT 1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?)))
            .transpose()?
    };

    match latest {
        Some((turn_id, state, _session, _seq))
            if !state
                .parse::<TurnState>()
                .map(|s| s.is_terminal())
                .unwrap_or(false) =>
        {
            // Live turn: fail it in place.
            conn.execute(
                "UPDATE turns SET state = 'failed', ended_at = ?1, updated_at = ?2 WHERE id = ?3",
                params![now, now, turn_id.as_str()],
            )
            .await?;
            {
                use cairn_db::stored_status::notifications as stored;
                let _ = stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator)
                    .await?;
            }
            let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                conn,
                &turn_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
        }
        other => {
            // Terminal or absent: append a synthetic failed turn so the latest
            // turn outcome is Failed. Carries the job's session if it has one.
            let (session_id, predecessor_id, sequence) = match other {
                Some((turn_id, _state, session, seq)) => (session, Some(turn_id), seq + 1),
                None => {
                    let session = {
                        let mut rows = conn
                            .query(
                                "SELECT current_session_id FROM jobs WHERE id = ?1",
                                (job_id,),
                            )
                            .await?;
                        rows.next()
                            .await?
                            .and_then(|row| row.opt_text(0).ok().flatten())
                            .unwrap_or_else(|| format!("rejected-{job_id}"))
                    };
                    (session, None, 1)
                }
            };
            let turn_id = ids::mint_child(job_id);
            conn.execute(
                "INSERT INTO turns (id, session_id, job_id, sequence, predecessor_id, state,
                                    start_reason, created_at, ended_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'failed', 'retry', ?6, ?6, ?6)",
                params![
                    turn_id.as_str(),
                    session_id.as_str(),
                    job_id,
                    sequence,
                    predecessor_id.as_deref(),
                    now
                ],
            )
            .await?;
            // The synthetic turn does not head the job, so it opens no failure
            // of its own; as a later turn it resolves the earlier ones.
            let _ = cairn_db::stored_status::notifications::turn_created(conn, job_id, now).await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
        }
    }
    Ok(())
}

/// Whether an issue is merged or closed: resolved, and so taking no more work.
pub async fn issue_is_terminal_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT 1 FROM issues WHERE id = ?1 AND status IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ") LIMIT 1"
            ),
            (issue_id,),
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

/// A node-backed job's derivation facts, gathered once for both the single-job
/// derivation and the execution sweep so the two can never drift, plus what a
/// missing-output Blocked reason names.
struct NodeJobFacts {
    facts: JobFacts,
    turn: TurnFacts,
    required_artifact_name: Option<String>,
}

impl NodeJobFacts {
    /// The same facts as a merged or closed issue reads them: nothing is live,
    /// the outcome is the latest work turn that reached one, and no node keeps
    /// standing (`long_running` rests Idle "until the issue is closed", and
    /// this is that moment).
    fn at_terminal_issue(&self) -> JobFacts {
        let mut facts = self.facts.clone();
        facts.live_turn = false;
        facts.turn_complete = matches!(self.turn.outcome_state, Some(TurnState::Complete));
        facts.turn_failed = matches!(self.turn.outcome_state, Some(TurnState::Failed));
        facts.long_running = false;
        facts.delivery = false;
        facts
    }
}

/// Every per-job read goes through `cache`, so a sweep over many jobs prepares
/// each of these questions once rather than once per job.
#[allow(clippy::too_many_arguments)]
async fn node_job_facts(
    cache: &StatementCache<'_>,
    job_id: &str,
    execution_id: &str,
    snapshot: &crate::models::ExecutionSnapshot,
    node_id: &str,
    all_edges_db: &[DbRecipeEdge],
    node_map_db: &HashMap<&str, &DbRecipeNode>,
    upstream_failed: bool,
) -> DbResult<NodeJobFacts> {
    let conn = cache.connection();
    let turn = turn_facts_with(cache, job_id).await?;
    let node = snapshot.recipe.nodes.iter().find(|node| node.id == node_id);
    let dag_ready =
        is_action_node_ready_with(cache, execution_id, node_id, all_edges_db, node_map_db).await?;
    // A node "requires output" when it has an effective output contract: the
    // schema of its single context-out edge target (an ArtifactNode, or a
    // downstream `pr`/action input port). This reuses the exact resolver that
    // tells the agent what to write, so the completion gate and the instruction
    // never drift.
    let downstream_schema =
        crate::inputs::find_downstream_artifact_schema_with_snapshot_conn(conn, snapshot, node_id)
            .await?;
    let requires_output = downstream_schema.is_some();
    let confirm_policy = downstream_schema
        .as_ref()
        .map(|schema| schema.confirm_policy);
    let required_artifact_name = downstream_schema
        .as_ref()
        .and_then(|schema| schema.artifact_name.clone());
    // The artifact fact is scoped to the terminal artifact name: a ctx-self
    // living doc's confirm flag must never resolve the job's gate.
    let artifact = artifact_fact(cache, job_id, required_artifact_name.as_deref()).await?;
    let output_abandoned = output_abandoned_fact(cache, job_id).await?;
    // Only a job that never had a turn row at all: a job whose only turn was
    // a refused launch has no work state either, and its launch's run ended
    // without attaching, which is not the job failing. Nor is a launch held
    // for want of supply (`supply_held`) or until another operation's branch
    // reservation is released (`reservation_held`): nothing has been decided
    // about it.
    let run_failed_without_turn = if turn.work_state.is_none() {
        cache
            .first(
                "SELECT status IN ('failed', 'crashed')
                    AND COALESCE(exit_reason, '') NOT IN ('user_stop', 'supply_held', 'reservation_held')
                    AND NOT EXISTS (SELECT 1 FROM turns WHERE job_id = ?1)
             FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (job_id,),
            )
            .await?
            .map(|row| row.i64(0))
            .transpose()?
            .unwrap_or(0)
            != 0
    } else {
        false
    };
    let long_running = crate::inputs::is_long_running_node(snapshot, node_id, requires_output);
    let terminal_retry_without_output = !long_running
        && artifact.is_none()
        && turn.work_end_reason == Some(crate::models::TurnEndReason::ProviderRetryTerminal);
    let facts = JobFacts {
        dag_ready,
        upstream_failed,
        live_turn: job_work_live(cache, job_id, &turn).await?,
        // Interrupt/cancel is a user-initiated pause, NOT a failure: the job
        // rests resumable (derives Pending) and never cascades to downstream.
        // Only a genuine agent/process failure terminalizes.
        turn_failed: matches!(turn.work_state, Some(TurnState::Failed))
            || run_failed_without_turn
            || terminal_retry_without_output,
        turn_complete: matches!(turn.work_state, Some(TurnState::Complete)),
        turn_truncated: turn.work_truncated(),
        checkpoint: gate_for(node, confirm_policy),
        resolution: if artifact.unwrap_or(false) {
            Resolution::Confirmed
        } else {
            Resolution::Pending
        },
        requires_output,
        artifact_present: artifact.is_some(),
        output_abandoned,
        long_running,
        delivery: crate::inputs::is_delivery_node(snapshot, node_id),
    };
    Ok(NodeJobFacts {
        facts,
        turn,
        required_artifact_name,
    })
}

/// Own failure is the ordinary projection with dependency failure disabled.
/// This includes an abandoned output contract, but never an inherited failure
/// or a missing-output Blocked gate.
pub(super) async fn node_failed_on_own_facts(
    cache: &StatementCache<'_>,
    job_id: &str,
    execution_id: &str,
    snapshot: &crate::models::ExecutionSnapshot,
    node_id: &str,
    all_edges_db: &[DbRecipeEdge],
    node_map_db: &HashMap<&str, &DbRecipeNode>,
) -> DbResult<bool> {
    let gathered = node_job_facts(
        cache,
        job_id,
        execution_id,
        snapshot,
        node_id,
        all_edges_db,
        node_map_db,
        false,
    )
    .await?;
    Ok(derive_job_status(&gathered.facts) == JobStatus::Failed)
}

/// The artifact a node-less job owes, read from the contract that owns it — the
/// same contracts [`reduce_delegated_child_job_conn`] completes against:
/// - a delegated child that is a packet's result target owes its packet's
///   artifact (an ephemeral call or a workflow);
/// - any other delegated child (a `create_child_task` sub-agent) owes the fixed
///   `result` artifact;
/// - a standalone workflow owes its own persisted `output_contract`'s artifact;
/// - anything else (a legacy node-less top-level job) owes nothing.
async fn node_less_required_artifact_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let row = {
        let mut rows = conn
            .query(
                "SELECT parent_job_id, agent_config_id, output_contract, execution_id
                 FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|r| {
                Ok::<_, DbError>((
                    r.opt_text(0)?,
                    r.opt_text(1)?,
                    r.opt_text(2)?,
                    r.opt_text(3)?,
                ))
            })
            .transpose()?
    };
    let Some((parent_job_id, agent_config_id, output_contract, execution_id)) = row else {
        return Ok(None);
    };
    if parent_job_id.is_none() {
        if agent_config_id.as_deref() != Some("workflow") {
            return Ok(None);
        }
        let Some(json) = output_contract else {
            return Ok(None);
        };
        let contract: crate::models::DelegatedOutputContract =
            serde_json::from_str(&json).map_err(|e| DbError::internal(e.to_string()))?;
        return Ok(Some(contract.artifact_name()));
    }
    let packet_artifact = match execution_id {
        Some(execution_id) => {
            crate::delegated_packets::find_by_result_job(conn, &execution_id, job_id)
                .await?
                .map(|packet| packet.output_contract.artifact_name())
        }
        None => None,
    };
    Ok(Some(
        packet_artifact.unwrap_or_else(|| "result".to_string()),
    ))
}

/// The settled status of a job with no recipe node to read a contract from (a
/// node-less delegated child or workflow, or a node no longer in its snapshot)
/// on a resolved issue.
///
/// A job that owes an artifact settles exactly as the node-less reducer would
/// complete it, read as the resolution reads facts: a completed outcome turn
/// without the artifact is not Complete, and a turn-less ephemeral call
/// completes on its artifact alone. A job that owes nothing settles from its
/// turn outcome, keeping a Complete or Failed it already holds.
async fn node_less_terminal_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    current: &JobStatus,
) -> DbResult<JobStatus> {
    let turn = turn_facts(conn, job_id).await?;
    let Some(required_name) = node_less_required_artifact_conn(conn, job_id).await? else {
        return Ok(match turn.outcome_state {
            Some(TurnState::Complete) => JobStatus::Complete,
            Some(TurnState::Failed) => JobStatus::Failed,
            _ if matches!(current, JobStatus::Complete | JobStatus::Failed) => current.clone(),
            _ => JobStatus::Cancelled,
        });
    };
    let cache = StatementCache::new(conn);
    let artifact_present = artifact_fact(&cache, job_id, Some(&required_name))
        .await?
        .is_some();
    let (turn_complete, turn_failed) = if turn.work_state.is_none() {
        // A turn-less call: its return artifact is its result, and a terminal
        // run without one is its failure.
        let run_terminal = latest_run_status_conn(conn, job_id)
            .await?
            .map(|s| is_terminal_run_status_str(&s))
            .unwrap_or(false);
        (artifact_present, !artifact_present && run_terminal)
    } else {
        (
            matches!(turn.outcome_state, Some(TurnState::Complete)),
            matches!(turn.outcome_state, Some(TurnState::Failed)),
        )
    };
    let facts = JobFacts {
        dag_ready: true,
        upstream_failed: false,
        live_turn: false,
        turn_failed,
        turn_complete,
        turn_truncated: false,
        checkpoint: CheckpointGate::None,
        resolution: Resolution::Pending,
        requires_output: true,
        artifact_present,
        output_abandoned: output_abandoned_fact(&cache, job_id).await?,
        long_running: false,
        delivery: false,
    };
    Ok(settle_for_terminal_issue(derive_job_status(&facts)))
}

/// Whether a `cancelled` job's cancel can only have come from a terminal
/// resolution's stop, so the resolution's settlement and a later reopen may
/// re-derive it.
///
/// `cancelled` is written four ways, and the job's own facts tell them apart
/// without a marker column:
/// - **supersession** freezes a whole execution, which the canonical fence
///   then reports;
/// - **node removal** archives a job whose node has left the snapshot;
/// - **restart** archives prior attempts of a node that stays in the snapshot,
///   beside a newer job for the same node;
/// - the **resolution stop** cancels what was live or queued on the issue.
///
/// So a cancel is the resolution's when the job is not thread-owned, its
/// execution is not superseded, and it is either node-less or the newest job
/// of a node still in its snapshot.
pub async fn is_resolution_cancel_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    let row = {
        let mut rows = conn
            .query(
                "SELECT execution_id, recipe_node_id, thread_id FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|r| Ok::<_, DbError>((r.opt_text(0)?, r.opt_text(1)?, r.opt_text(2)?)))
            .transpose()?
    };
    let Some((execution_id, recipe_node_id, thread_id)) = row else {
        return Ok(false);
    };
    if thread_id.is_some() {
        return Ok(false);
    }
    let Some(execution_id) = execution_id else {
        // Neither archival nor supersession touches an execution-less job.
        return Ok(true);
    };
    if crate::canonical::fence_for_job_conn(conn, job_id)
        .await?
        .is_superseded()
    {
        return Ok(false);
    }
    let Some(node_id) = recipe_node_id else {
        return Ok(true);
    };
    // An execution with no readable snapshot cannot say whether the node was
    // removed, so its cancel is not claimed for the resolution.
    let Ok(snapshot) = load_execution_snapshot_conn(conn, &execution_id).await else {
        return Ok(false);
    };
    if !snapshot.recipe.nodes.iter().any(|node| node.id == node_id) {
        return Ok(false);
    }
    let mut rows = conn
        .query(
            "SELECT id FROM jobs WHERE execution_id = ?1 AND recipe_node_id = ?2
             ORDER BY created_at DESC, rowid DESC LIMIT 1",
            params![execution_id.as_str(), node_id.as_str()],
        )
        .await?;
    let newest = crate::storage::next_opt_text(&mut rows, 0).await?;
    Ok(newest.as_deref() == Some(job_id))
}

/// Derive the status a job settles to on a merged or closed issue.
///
/// A node-backed job derives from its normal facts as the resolution reads them
/// ([`NodeJobFacts::at_terminal_issue`]), then [`settle_for_terminal_issue`]
/// keeps Complete and Failed and cancels everything else. That keeps today's
/// Complete rule exactly, output contract and User confirm gate included.
pub async fn derive_terminal_issue_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    execution_id: Option<&str>,
    recipe_node_id: Option<&str>,
    current: &JobStatus,
) -> DbResult<JobStatus> {
    if let (Some(execution_id), Some(node_id)) = (execution_id, recipe_node_id) {
        let graph = SnapshotGraph::load(conn, execution_id).await?;
        if graph
            .snapshot
            .recipe
            .nodes
            .iter()
            .any(|node| node.id == node_id)
        {
            let cache = StatementCache::new(conn);
            let upstream_failed =
                dependency_impossible_nodes(&cache, execution_id, &graph.snapshot, &HashSet::new())
                    .await?
                    .contains(node_id);
            let gathered = graph
                .node_job_facts(&cache, job_id, execution_id, node_id, upstream_failed)
                .await?;
            return Ok(settle_for_terminal_issue(derive_job_status(
                &gathered.at_terminal_issue(),
            )));
        }
    }
    node_less_terminal_status_conn(conn, job_id, current).await
}

/// An execution's snapshot with its nodes and edges in the shape readiness
/// reads, prepared once for a single job's derivation.
struct SnapshotGraph {
    snapshot: crate::models::ExecutionSnapshot,
    nodes: Vec<DbRecipeNode>,
    edges: Vec<DbRecipeEdge>,
}

impl SnapshotGraph {
    async fn load(
        conn: &cairn_db::storage::TrackedConnection,
        execution_id: &str,
    ) -> DbResult<Self> {
        let snapshot = load_execution_snapshot_conn(conn, execution_id).await?;
        Ok(SnapshotGraph {
            nodes: snapshot_nodes_to_db(&snapshot),
            edges: snapshot_edges_to_db(&snapshot),
            snapshot,
        })
    }

    async fn node_job_facts(
        &self,
        cache: &StatementCache<'_>,
        job_id: &str,
        execution_id: &str,
        node_id: &str,
        upstream_failed: bool,
    ) -> DbResult<NodeJobFacts> {
        let node_map: HashMap<&str, &DbRecipeNode> =
            self.nodes.iter().map(|n| (n.id.as_str(), n)).collect();
        node_job_facts(
            cache,
            job_id,
            execution_id,
            &self.snapshot,
            node_id,
            &self.edges,
            &node_map,
            upstream_failed,
        )
        .await
    }
}

/// Derive a node-backed job's status from its facts, ignoring the sticky
/// overrides (`Cancelled`) that [`recompute_job_status_conn`] applies first.
pub async fn derive_node_job_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    execution_id: &str,
    node_id: &str,
) -> DbResult<JobStatus> {
    let graph = SnapshotGraph::load(conn, execution_id).await?;
    let cache = StatementCache::new(conn);
    let upstream_failed =
        dependency_impossible_nodes(&cache, execution_id, &graph.snapshot, &HashSet::new())
            .await?
            .contains(node_id);
    let gathered = graph
        .node_job_facts(&cache, job_id, execution_id, node_id, upstream_failed)
        .await?;
    Ok(derive_job_status(&gathered.facts))
}

/// A job held Blocked because its turn ended without the output it owes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingOutput {
    /// The artifact it owes (`plan`, `create-pr`), when its contract names one.
    pub output_name: Option<String>,
    /// When the work turn that should have produced it ended.
    pub since: Option<i64>,
}

/// Whether a node-backed job is blocked on a missing output, read through the
/// same facts and the same rule ([`blocked_on_missing_output`]) the sweep
/// derives its status from, so the passive mark can never disagree with it.
///
/// Dependency failure is passed as `false`, as [`node_failed_on_own_facts_conn`]
/// does: the missing-output gate is rung 3 of the projection and outranks the
/// upstream cascade, so the answer does not depend on it.
pub async fn missing_output_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    execution_id: &str,
    node_id: &str,
) -> DbResult<Option<MissingOutput>> {
    let graph = SnapshotGraph::load(conn, execution_id).await?;
    let gathered = graph
        .node_job_facts(
            &StatementCache::new(conn),
            job_id,
            execution_id,
            node_id,
            false,
        )
        .await?;
    Ok(
        blocked_on_missing_output(&gathered.facts).then_some(MissingOutput {
            output_name: gathered.required_artifact_name,
            since: gathered.turn.work_ended_at,
        }),
    )
}

/// The log line a missing-output Blocked change carries, or `None` for every
/// other change. Never a message: see
/// [`JobStatusChange::emits_blocked_lifecycle_message`].
fn missing_output_reason(
    derived: &JobStatus,
    facts: &JobFacts,
    required_artifact_name: Option<&str>,
) -> Option<String> {
    (*derived == JobStatus::Blocked && blocked_on_missing_output(facts)).then(|| {
        format!(
            "agent ended its turn without producing required output{}",
            required_artifact_name
                .map(|name| format!(": `{name}`"))
                .unwrap_or_default()
        )
    })
}

/// Lift the jobs a terminal resolution cancelled back onto their facts, once
/// their issue has reopened.
///
/// A job is lifted only when [`is_resolution_cancel_conn`] attributes its
/// cancel to the resolution — not a node removal, a restart archive, or a
/// supersession — and it is node-backed (a node-less child's status belongs
/// to its reducer, not to this derivation). A lifted job takes the status
/// its facts derive without any terminal input — an interrupted builder rests
/// Pending exactly as it would on an active issue, and the next advance of its
/// execution claims it. Each touched execution is then swept so its dependents
/// re-derive against the lifted statuses.
///
/// Call this after the issue's own status has been recomputed off its
/// resolution, or the sweep would still read the issue as resolved.
pub async fn rederive_after_reopen_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Vec<String>> {
    let candidates = {
        let mut rows = conn
            .query(
                "SELECT id, execution_id, recipe_node_id FROM jobs
                 WHERE issue_id = ?1 AND status = 'cancelled' AND thread_id IS NULL
                   AND execution_id IS NOT NULL AND recipe_node_id IS NOT NULL",
                (issue_id,),
            )
            .await?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await? {
            candidates.push((row.text(0)?, row.text(1)?, row.text(2)?));
        }
        candidates
    };

    let mut lifted = Vec::new();
    let mut executions: Vec<String> = Vec::new();
    for (job_id, execution_id, node_id) in candidates {
        if !is_resolution_cancel_conn(conn, &job_id).await? {
            continue;
        }
        let derived = derive_node_job_status_conn(conn, &job_id, &execution_id, &node_id).await?;
        check_reachable(&JobStatus::Cancelled, &derived, &job_id);
        write_job_status(conn, &job_id, &JobStatus::Cancelled, &derived).await?;
        if !derived.is_terminal() {
            conn.execute(
                "UPDATE jobs SET completed_at = NULL WHERE id = ?1",
                (job_id.as_str(),),
            )
            .await?;
        }
        lifted.push(job_id);
        if !executions.contains(&execution_id) {
            executions.push(execution_id);
        }
    }
    for execution_id in &executions {
        project_execution_jobs_conn(
            conn,
            execution_id,
            &HashSet::new(),
            &HashSet::new(),
            ProjectionCause::ExplicitReopen,
            TransactionShare::Shared,
        )
        .await?;
    }
    Ok(lifted)
}

async fn execution_issue_id_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT issue_id FROM executions WHERE id = ?1",
            (execution_id,),
        )
        .await?;
    crate::storage::next_opt_text(&mut rows, 0).await
}

async fn load_sweep_jobs(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Vec<SweepJob>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT j.id, j.recipe_node_id, j.parent_job_id, j.status, j.issue_id,
                        j.project_id, j.completed_at, j.parent_tool_use_id,
                        {} AS thread_session
                 FROM jobs j WHERE j.execution_id = ?1",
                thread_session_sql()
            ),
            (execution_id,),
        )
        .await?;
    let mut jobs = Vec::new();
    while let Some(row) = rows.next().await? {
        let status: JobStatus = row
            .text(3)?
            .parse()
            .map_err(|e: String| DbError::internal(e))?;
        jobs.push(SweepJob {
            id: row.text(0)?,
            recipe_node_id: row.opt_text(1)?,
            parent_job_id: row.opt_text(2)?,
            status,
            issue_id: row.opt_text(4)?,
            project_id: row.text(5)?,
            parent_tool_use_id: row.opt_text(7)?,
            thread_session: row.i64(8)? != 0,
        });
    }
    Ok(jobs)
}

/// Write a derived job status, with the side effects its edge carries.
///
/// A derived edge into Cancelled closes the job's open sessions too, in the
/// same write: every derived cancel comes through here (settling onto a
/// resolved issue, the node-less default, the boot settlement of stranded
/// jobs), and a cancelled job left holding an open session would take turns
/// the cancel was meant to end and give the operator no reason when refused.
/// The reason is the issue's resolution when it has one.
pub async fn write_job_status(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    from: &JobStatus,
    to: &JobStatus,
) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    match to {
        // Entering Running from Pending is a start — stamp started_at.
        JobStatus::Running if *from == JobStatus::Pending => {
            conn.execute(
                "UPDATE jobs SET status = ?1, started_at = ?2, updated_at = ?3 WHERE id = ?4",
                params![to.to_string(), now, now, job_id],
            )
            .await?;
        }
        JobStatus::Complete | JobStatus::Failed | JobStatus::Cancelled => {
            conn.execute(
                "UPDATE jobs SET status = ?1, completed_at = ?2, updated_at = ?3 WHERE id = ?4",
                params![to.to_string(), now, now, job_id],
            )
            .await?;
            if *to == JobStatus::Cancelled && *from != JobStatus::Cancelled {
                let issue_status = {
                    let mut rows = conn
                        .query(
                            "SELECT i.status FROM jobs j JOIN issues i ON i.id = j.issue_id
                              WHERE j.id = ?1",
                            (job_id,),
                        )
                        .await?;
                    crate::storage::next_opt_text(&mut rows, 0).await?
                };
                super::snapshot_edit::close_job_sessions_conn(
                    conn,
                    job_id,
                    super::snapshot_edit::SessionCloseReason::for_issue_status(
                        issue_status.as_deref(),
                    ),
                    now,
                )
                .await?;
            }
        }
        _ => {
            conn.execute(
                "UPDATE jobs SET status = ?1, updated_at = ?2 WHERE id = ?3",
                params![to.to_string(), now, job_id],
            )
            .await?;
        }
    }
    let _ =
        cairn_db::stored_status::notifications::job_status_written(conn, job_id, &to.to_string())
            .await?;
    if frees_capacity(from, to) {
        conn.on_commit(cairn_db::admission_hint::evidence_changed);
    }
    Ok(())
}

/// Whether a job moving `from` -> `to` may release an execution the queue
/// holds. Leaving `pending`/`running` may free an activity slot; ending from
/// any nonterminal status also changes the execution's admission evidence.
/// Head-turn transitions signal separately because job status can remain
/// `running` while the head becomes parked or stopped.
pub(crate) fn frees_capacity(from: &JobStatus, to: &JobStatus) -> bool {
    let working = |status: &JobStatus| matches!(status, JobStatus::Pending | JobStatus::Running);
    (working(from) && !working(to)) || (!from.is_terminal() && to.is_terminal())
}

/// Soft invariant check. Derivation is truth, so a surprising edge is logged for
/// observability rather than blocking the write. Deliberately distinct text from
/// the legacy "Invalid job transition" assertion.
pub fn check_reachable(from: &JobStatus, to: &JobStatus, job_id: &str) {
    use JobStatus::*;
    let reachable = matches!(
        (from, to),
        (Pending, Running | Blocked | Failed | Complete | Idle)
            | (Running, Complete | Failed | Blocked | Pending | Idle)
            | (Blocked, Complete | Failed | Pending | Running | Idle)
            | (Complete, Running | Pending)
            | (Failed, Running | Pending)
            | (Idle, Running | Pending | Complete | Failed | Blocked)
            // Settling onto a merged or closed issue, and lifting off it again
            // when the issue reopens.
            | (Pending | Running | Blocked | Idle, Cancelled)
            | (Cancelled, Pending | Running | Blocked | Idle | Complete | Failed)
    );
    if !reachable {
        log::warn!("job-status projection: unexpected transition {from} -> {to} for {job_id}");
    }
}

fn topo_order(node_ids: &[&str], control: &[(String, String)]) -> Vec<String> {
    let mut indeg: HashMap<&str, usize> = node_ids.iter().map(|id| (*id, 0usize)).collect();
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for (s, t) in control {
        if indeg.contains_key(s.as_str()) && indeg.contains_key(t.as_str()) {
            adj.entry(s.as_str()).or_default().push(t.as_str());
            *indeg.get_mut(t.as_str()).unwrap() += 1;
        }
    }
    let mut queue: VecDeque<&str> = node_ids
        .iter()
        .filter(|id| indeg.get(**id).copied().unwrap_or(0) == 0)
        .copied()
        .collect();
    let mut order: Vec<String> = Vec::new();
    while let Some(n) = queue.pop_front() {
        order.push(n.to_string());
        if let Some(ts) = adj.get(n) {
            for t in ts.clone() {
                let d = indeg.get_mut(t).unwrap();
                *d -= 1;
                if *d == 0 {
                    queue.push_back(t);
                }
            }
        }
    }
    // Cycle/disconnected safety: append any node the topo walk did not emit.
    for id in node_ids {
        if !order.iter().any(|o| o == id) {
            order.push((*id).to_string());
        }
    }
    order
}

/// Recompute one job's status from its facts without writing. The execution
/// sweep computes the recipe-backed branch's same facts in bulk.
pub async fn recompute_job_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<JobStatus> {
    let jobs_one = {
        let mut rows = conn
            .query(
                &format!(
                    "SELECT j.execution_id, j.recipe_node_id, j.status, j.parent_job_id,
                            j.agent_config_id, {} AS thread_session, j.issue_id
                     FROM jobs j WHERE j.id = ?1",
                    thread_session_sql()
                ),
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|row| {
                Ok::<_, DbError>((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                    row.i64(5)? != 0,
                    row.opt_text(6)?,
                ))
            })
            .transpose()?
    };
    let Some((
        execution_id,
        recipe_node_id,
        current_status,
        parent_job_id,
        agent_config_id,
        thread_session,
        issue_id,
    )) = jobs_one
    else {
        return Err(DbError::internal(format!("job not found: {job_id}")));
    };
    let current_status = current_status
        .parse::<JobStatus>()
        .map_err(DbError::internal)?;

    // Cancelled remains the explicit sticky override for every job, with one
    // exception: on a merged or closed issue, a cancel the resolution's own stop
    // wrote is re-derived, so a job that had already recorded its outcome (an
    // idle coordinator whose work completed) settles to that outcome rather than
    // to the stop's archive. Complete and Failed remain derivable for recipe
    // jobs so a delayed retry can make them live again.
    if current_status == JobStatus::Cancelled {
        if let Some(issue_id) = issue_id.as_deref() {
            if issue_is_terminal_conn(conn, issue_id).await?
                && is_resolution_cancel_conn(conn, job_id).await?
            {
                return derive_terminal_issue_status_conn(
                    conn,
                    job_id,
                    execution_id.as_deref(),
                    recipe_node_id.as_deref(),
                    &current_status,
                )
                .await;
            }
        }
        return Ok(current_status);
    }

    // A closed thread's terminal outcome is durable. Being a thread's session
    // changes how a resumable session rests, but it must not erase Complete or
    // Failed merely because no process is currently live.
    if thread_session && current_status.is_terminal() {
        return Ok(current_status);
    }

    // Execution-less terminal outcomes are explicit, sticky decisions. In
    // particular, delegated parents resolve from the child job's terminal
    // status, so recomputation must never turn that durable result into Idle.
    if execution_id.is_none() && current_status.is_terminal() {
        return Ok(current_status);
    }

    // A merged or closed issue takes no more work: every job on it settles to
    // the outcome it recorded, or to Cancelled. This precedes the delegated
    // child and workflow early return below, so node-less children settle too
    // rather than keeping whatever status they held at resolution. A thread's
    // session job is excluded: dormancy governs it. Its tasks are ordinary jobs
    // and settle like any other.
    if !thread_session {
        if let Some(issue_id) = issue_id.as_deref() {
            if issue_is_terminal_conn(conn, issue_id).await? {
                return derive_terminal_issue_status_conn(
                    conn,
                    job_id,
                    execution_id.as_deref(),
                    recipe_node_id.as_deref(),
                    &current_status,
                )
                .await;
            }
        }
    }

    // Node-less delegated children and workflow jobs are reduced by
    // reduce_delegated_child_job_conn; their status represents an outcome
    // rather than the liveness-only projection used by true standalone jobs.
    if execution_id.is_none()
        && (parent_job_id.is_some() || agent_config_id.as_deref() == Some("workflow"))
    {
        return Ok(current_status);
    }

    let cache = StatementCache::new(conn);
    let turn = turn_facts_with(&cache, job_id).await?;

    // A thread's session job remains a session after it acquires a passive host
    // execution. Its status is liveness-only in both shapes: live work runs,
    // otherwise the warm session rests Idle. The thread's tasks carry its
    // `thread_id` too, but they are ordinary jobs and derive from their facts.
    if thread_session {
        return Ok(if job_work_live(&cache, job_id, &turn).await? {
            JobStatus::Running
        } else {
            JobStatus::Idle
        });
    }

    // Other true standalone jobs have no DAG outcome to derive.
    // Their status is only the cached answer to whether work is currently alive:
    // a live head turn, admitted run, or detached batch means Running;
    // otherwise the warm, resumable session is Idle.
    if execution_id.is_none() {
        return Ok(if job_work_live(&cache, job_id, &turn).await? {
            JobStatus::Running
        } else {
            JobStatus::Idle
        });
    }

    let execution_id = execution_id
        .ok_or_else(|| DbError::internal(format!("job has no execution_id: {job_id}")))?;
    let recipe_node_id = recipe_node_id
        .ok_or_else(|| DbError::internal(format!("job has no recipe_node_id: {job_id}")))?;

    derive_node_job_status_conn(conn, job_id, &execution_id, &recipe_node_id).await
}

/// Everything one execution sweep observed, for the effect emission that
/// follows it.
///
/// The job diffs and the terminal edges are gathered together because they are
/// the same transaction's findings. An edge cannot be recovered afterwards: by
/// the time the write commits, "is this issue terminal" reads true forever, and
/// only the sweep that crossed the boundary can say that it did.
#[derive(Debug, Default)]
pub struct RecomputeOutcome {
    /// Job statuses this sweep rewrote.
    pub changes: Vec<JobStatusChange>,
    /// Issues this sweep moved from non-terminal to terminal.
    pub newly_terminal_issue_ids: Vec<String>,
    /// The swept execution's issue, if it has one.
    pub issue_id: Option<String>,
    /// The swept execution's project, so the execution and issue changes it
    /// announces can be scoped to one project's projections.
    pub project_id: Option<String>,
}

/// Sweep every job in an execution in topological order, writing changed caches
/// and recomputing execution + issue status. Returns the diffs and the terminal
/// edges for effect emission.
///
/// On a merged or closed issue the sweep settles instead of deriving: every
/// non-cancelled job other than a thread's session — node-backed or not —
/// takes the status [`derive_terminal_issue_status_conn`] would give it, with no
/// DAG claim guard (no launch on a resolved issue is real work), and each change
/// carries [`ChangeCause::IssueResolved`] so it is published quietly.
pub async fn recompute_execution_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    claimed_launch_job_ids: &HashSet<String>,
) -> DbResult<RecomputeOutcome> {
    sweep_execution_jobs_conn(conn, execution_id, claimed_launch_job_ids, &HashSet::new()).await
}

/// [`recompute_execution_jobs_conn`] with a set of jobs to settle rather than
/// derive, as a resolved issue settles all of its jobs.
///
/// A job in `settle_job_ids` is stranded work a defective release left cached
/// non-terminal. It takes the settled status — its recorded Complete or Failed
/// outcome, otherwise Cancelled — and its change carries
/// [`ChangeCause::Repaired`]. Settling rather than re-deriving is what keeps a
/// stranded job whose last turn was interrupted from deriving Pending and being
/// relaunched by the next advance of its execution. A thread's session job and
/// a cancelled job are never settled. Every other job in the execution derives
/// exactly as [`recompute_execution_jobs_conn`] derives it.
pub async fn sweep_execution_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    claimed_launch_job_ids: &HashSet<String>,
    settle_job_ids: &HashSet<String>,
) -> DbResult<RecomputeOutcome> {
    project_execution_jobs_conn(
        conn,
        execution_id,
        claimed_launch_job_ids,
        settle_job_ids,
        ProjectionCause::Live,
        TransactionShare::Shared,
    )
    .await
}

#[derive(Clone, Copy)]
enum ProjectionCause {
    Live,
    QuietRepair,
    // Explicit unresolve already advanced the issue identity before lifting jobs.
    ExplicitReopen,
}

/// Whether a sweep is the whole of its write transaction.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TransactionShare {
    /// Nothing else writes in this transaction, so a sweep that changes no
    /// job writes nothing at all and need not fence the execution row (see
    /// [`crate::transitions::outcome::recompute_execution_status_if_changed_conn`]).
    Alone,
    /// The caller may have changed status inputs in this transaction already.
    Shared,
}

async fn project_execution_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    claimed_launch_job_ids: &HashSet<String>,
    settle_job_ids: &HashSet<String>,
    cause: ProjectionCause,
    share: TransactionShare,
) -> DbResult<RecomputeOutcome> {
    let quiet_repair = matches!(cause, ProjectionCause::QuietRepair);
    let Some(snapshot) = load_projectable_snapshot_conn(conn, execution_id).await? else {
        return Ok(RecomputeOutcome::default());
    };
    let all_nodes_db = snapshot_nodes_to_db(&snapshot);
    let all_edges_db = snapshot_edges_to_db(&snapshot);
    let node_map_db: HashMap<&str, &DbRecipeNode> =
        all_nodes_db.iter().map(|n| (n.id.as_str(), n)).collect();

    let control: Vec<(String, String)> = snapshot
        .recipe
        .edges
        .iter()
        .filter(|e| e.edge_type.to_string() == "control")
        .map(|e| (e.source_node_id.clone(), e.target_node_id.clone()))
        .collect();

    // One statement cache for the whole sweep: the dependency analysis and the
    // job walk below ask the same questions of every job.
    let cache = StatementCache::new(conn);
    let jobs = load_sweep_jobs(conn, execution_id).await?;
    let impossible =
        dependency_impossible_nodes(&cache, execution_id, &snapshot, claimed_launch_job_ids)
            .await?;
    let mut node_jobs: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, j) in jobs.iter().enumerate() {
        if let Some(nid) = &j.recipe_node_id {
            node_jobs.entry(nid.clone()).or_default().push(i);
        }
    }
    let mut status: HashMap<String, JobStatus> = jobs
        .iter()
        .map(|j| (j.id.clone(), j.status.clone()))
        .collect();

    let node_ids: Vec<&str> = snapshot
        .recipe
        .nodes
        .iter()
        .map(|n| n.id.as_str())
        .collect();
    let order = topo_order(&node_ids, &control);

    let (issue_id, project_id) = execution_placement_conn(conn, execution_id).await?;
    let issue_terminal = match issue_id.as_deref() {
        Some(issue_id) => issue_is_terminal_conn(conn, issue_id).await?,
        None => false,
    };

    let mut changes = Vec::new();

    // A thread's host execution is passive machinery, not a workflow that must
    // complete. Thread session jobs are intentionally node-less in the modern
    // empty-host recipe, so project every session job independently of the
    // recipe's node order. This also covers historical hosts that did retain a
    // recipe node id. The tasks a thread spawns live in the same execution but
    // are ordinary delegated jobs: they derive through the DAG walk below.
    for j in jobs.iter().filter(|job| job.thread_session) {
        if j.status.is_terminal() {
            continue;
        }
        let turn = turn_facts_with(&cache, &j.id).await?;
        let derived = if job_work_live(&cache, &j.id, &turn).await?
            || claimed_launch_job_ids.contains(&j.id)
        {
            JobStatus::Running
        } else {
            JobStatus::Idle
        };
        let current = status
            .get(&j.id)
            .cloned()
            .unwrap_or_else(|| j.status.clone());
        if derived != current {
            check_reachable(&current, &derived, &j.id);
            write_job_status(conn, &j.id, &current, &derived).await?;
            status.insert(j.id.clone(), derived.clone());
            changes.push(JobStatusChange::for_sweep_job(
                j,
                current,
                derived,
                ChangeCause::Derived,
                None,
            ));
        }
    }

    let mut visited: HashSet<usize> = HashSet::new();
    for node_id in &order {
        let Some(idxs) = node_jobs.get(node_id).cloned() else {
            continue;
        };
        for i in idxs {
            visited.insert(i);
            let j = &jobs[i];
            // Thread sessions were projected above because modern hosts have no
            // recipe node at all and session identity, not DAG position,
            // defines them.
            if j.thread_session {
                continue;
            }
            // Cancelled jobs are archived (node removed or restarted, or the
            // execution superseded): leave their status untouched and never let
            // the projection re-derive them. The one exception is the cancel a
            // resolution's stop wrote, which settles on the resolved issue.
            if j.status == JobStatus::Cancelled
                && !(issue_terminal && is_resolution_cancel_conn(conn, &j.id).await?)
            {
                continue;
            }
            let upstream_failed = impossible.contains(node_id);

            let gathered = node_job_facts(
                &cache,
                &j.id,
                execution_id,
                &snapshot,
                node_id,
                &all_edges_db,
                &node_map_db,
                upstream_failed,
            )
            .await?;
            let current = status
                .get(&j.id)
                .cloned()
                .unwrap_or_else(|| j.status.clone());

            let (derived, cause) = if issue_terminal || settle_job_ids.contains(&j.id) {
                (
                    settle_for_terminal_issue(derive_job_status(&gathered.at_terminal_issue())),
                    if issue_terminal {
                        ChangeCause::IssueResolved
                    } else {
                        ChangeCause::Repaired
                    },
                )
            } else {
                let derived = derive_job_status(&gathered.facts);
                // Preserve Running only during the real start-gap. A pending
                // turn or starting/live run already derives Running above; the
                // remaining evidence is the orchestrator's in-memory launch
                // claim. Once none of those facts exists, Running is stale and
                // Pending must be written.
                if current == JobStatus::Running
                    && derived == JobStatus::Pending
                    && claimed_launch_job_ids.contains(&j.id)
                {
                    continue;
                }
                let cause = if derived == JobStatus::Failed
                    && upstream_failed
                    && !gathered.facts.turn_failed
                {
                    ChangeCause::InheritedFailure
                } else {
                    ChangeCause::Derived
                };
                (derived, cause)
            };
            if derived != current {
                // C4: distinguish Blocked-on-missing-output from Blocked-for-
                // approval so the surfaced reason is actionable. The process is
                // warm/idle; writing the artifact recomputes it to Complete.
                let blocked_reason = missing_output_reason(
                    &derived,
                    &gathered.facts,
                    gathered.required_artifact_name.as_deref(),
                );
                check_reachable(&current, &derived, &j.id);
                write_job_status(conn, &j.id, &current, &derived).await?;
                status.insert(j.id.clone(), derived.clone());
                changes.push(JobStatusChange::for_sweep_job(
                    j,
                    current,
                    derived,
                    cause,
                    blocked_reason,
                ));
            }
        }
    }

    // The DAG walk above reaches only jobs whose node is in the snapshot. On a
    // resolved issue every other job settles too — node-less delegated children,
    // and nodes no longer in the snapshot — from its turn outcome alone, and so
    // does any such job a repair asked to settle.
    if issue_terminal || !settle_job_ids.is_empty() {
        for (i, j) in jobs.iter().enumerate() {
            if visited.contains(&i) || j.thread_session {
                continue;
            }
            if !issue_terminal && !settle_job_ids.contains(&j.id) {
                continue;
            }
            if j.status == JobStatus::Cancelled
                && !(issue_terminal && is_resolution_cancel_conn(conn, &j.id).await?)
            {
                continue;
            }
            let current = status
                .get(&j.id)
                .cloned()
                .unwrap_or_else(|| j.status.clone());
            let derived = node_less_terminal_status_conn(conn, &j.id, &current).await?;
            if derived != current {
                check_reachable(&current, &derived, &j.id);
                write_job_status(conn, &j.id, &current, &derived).await?;
                status.insert(j.id.clone(), derived.clone());
                changes.push(JobStatusChange::for_sweep_job(
                    j,
                    current,
                    derived,
                    if issue_terminal {
                        ChangeCause::IssueResolved
                    } else {
                        ChangeCause::Repaired
                    },
                    None,
                ));
            }
        }
    }

    if share == TransactionShare::Alone && changes.is_empty() {
        crate::transitions::outcome::recompute_execution_status_if_changed_conn(conn, execution_id)
            .await?;
    } else {
        recompute_execution_status_conn(conn, execution_id).await?;
    }
    let mut newly_terminal_issue_ids = Vec::new();
    if let Some(issue_id) = issue_id.as_deref() {
        let status_write = if matches!(cause, ProjectionCause::ExplicitReopen) {
            crate::transitions::outcome::recompute_issue_status_after_unresolve_conn(conn, issue_id)
                .await?
        } else {
            recompute_issue_status_conn(conn, issue_id).await?
        };
        if status_write.became_terminal {
            newly_terminal_issue_ids.push(issue_id.to_string());
        }
    }

    if quiet_repair {
        for change in &mut changes {
            change.cause = ChangeCause::Repaired;
        }
        // Suppress the resolution edge as well as job-level effects, durably:
        // a later boot must not interpret this repair as a missed live notice.
        if let Some(issue_id) = issue_id.as_deref() {
            conn.execute(
                "UPDATE issues SET quiet_failure_generation = resolution_generation
                 WHERE id = ?1 AND status = 'failed'",
                (issue_id,),
            )
            .await?;
        }
        newly_terminal_issue_ids.clear();
    }
    Ok(RecomputeOutcome {
        changes,
        newly_terminal_issue_ids,
        issue_id,
        project_id,
    })
}

/// An execution's snapshot for a sweep, or `None` when the snapshot itself
/// cannot be projected: absent, or a stored value that no longer parses
/// (both are [`DbError::Row`]). The sweep leaves such an execution as it is,
/// since no later attempt could do better. Every other error, a failed or
/// interrupted read among them, fails the sweep, so its waiting callers and
/// its execution's repair debt see that it covered nothing.
async fn load_projectable_snapshot_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<crate::models::ExecutionSnapshot>> {
    match load_execution_snapshot_conn(conn, execution_id).await {
        Ok(snapshot) => Ok(Some(snapshot)),
        Err(DbError::Row(error)) => {
            log::warn!("Preserving execution {execution_id}: cannot derive its snapshot: {error}");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// An execution's issue and project. `executions.project_id` is nullable on
/// older rows, so the issue supplies it.
async fn execution_placement_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<(Option<String>, Option<String>)> {
    let mut rows = conn
        .query(
            "SELECT e.issue_id, COALESCE(e.project_id, i.project_id)
             FROM executions e LEFT JOIN issues i ON i.id = e.issue_id
             WHERE e.id = ?1",
            (execution_id,),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok((row.opt_text(0)?, row.opt_text(1)?)),
        None => Ok((None, None)),
    }
}

/// Terminalize a node-less delegated child job (an ephemeral call, a workflow,
/// or a packet-less `create_child_task` sub-agent such as a cross-node task)
/// directly from its turn + artifact facts.
///
/// The execution sweep ([`recompute_execution_jobs_conn`]) only reduces jobs
/// bound to a recipe node; it iterates the snapshot's recipe nodes and touches a
/// job only through its `recipe_node_id`. A delegated child that carries a
/// *pre-materialized* packet (`create_call_packet` — an ephemeral call or a
/// workflow) has `recipe_node_id IS NULL` and is never lowered into a synthetic
/// node, so it never appears in the sweep and [`recompute_job`] is a silent
/// no-op for it. Without this its job status stays `running` after its run
/// finalizes; its delegated packet (which resolves off the child's JOB status in
/// `refresh_packet_state`) then never reaches a terminal state, and a durably
/// suspended caller blocked on the resume gate hangs forever (CAIRN-2559).
///
/// This closes that gap: run it at the same turn-end sites as `recompute_job`,
/// immediately before `try_resume_delegated_parent`, so the resolved packet
/// wakes the caller in the same finalize pass. Returns the terminal status it
/// wrote, or `None` when there was nothing to do — a node-backed job (the
/// sweep's responsibility), a top-level job, an already-terminal child, or a
/// non-terminal outcome (a live turn, or a crash whose interrupted turn must
/// stay resumable so re-dispatch can replay).
pub async fn reduce_delegated_child_job_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<JobStatus>> {
    reduce_delegated_child_job_with_caller_gone_conn(conn, job_id, false).await
}

/// Reduce a delegated child after the caller's liveness has been established.
/// `caller_gone` is positive proof supplied by the host, never an age heuristic.
/// It permits settlement of packet-backed calls that never acquired a run.
pub async fn reduce_delegated_child_job_with_caller_gone_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    caller_gone: bool,
) -> DbResult<Option<JobStatus>> {
    let row = {
        let mut rows = conn
            .query(
                "SELECT recipe_node_id, parent_job_id, status, execution_id, agent_config_id
                 FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|r| {
                Ok::<_, DbError>((
                    r.opt_text(0)?,
                    r.opt_text(1)?,
                    r.text(2)?,
                    r.opt_text(3)?,
                    r.opt_text(4)?,
                ))
            })
            .transpose()?
    };
    let Some((recipe_node_id, parent_job_id, status_str, execution_id, agent_config_id)) = row
    else {
        return Ok(None);
    };
    // Node-backed jobs (including the synthetic `delegated-*-agent` nodes the DAG
    // expander mints for Task-tool delegations) are the execution sweep's
    // responsibility. A pre-materialized node-less delegated CHILD needs this
    // direct reduction; so does a **standalone workflow** — a top-level node-less
    // workflow job (`parent_job_id IS NULL`, agent_config_id 'workflow') launched
    // from the UI with no caller (CAIRN-2651), which the sweep skips just the
    // same. A parent-less non-workflow top-level job stays the sweep's job.
    if recipe_node_id.is_some() {
        return Ok(None);
    }
    let is_standalone_workflow =
        parent_job_id.is_none() && agent_config_id.as_deref() == Some("workflow");
    if parent_job_id.is_none() && !is_standalone_workflow {
        return Ok(None);
    }
    let current: JobStatus = status_str.parse().map_err(DbError::internal)?;
    if matches!(
        current,
        JobStatus::Complete | JobStatus::Failed | JobStatus::Cancelled
    ) {
        return Ok(None);
    }

    // The artifact this job owes, from the contract that owns it: a packet's
    // result target owes its packet's artifact, a packet-less child (a
    // `create_child_task` sub-agent) owes the fixed `result`, and a standalone
    // workflow owes its own persisted contract's artifact. The completion gate
    // below requires that artifact, so a child that never wrote it derives
    // Blocked, which this reducer never writes.
    let Some(required_name) = node_less_required_artifact_conn(conn, job_id).await? else {
        return Ok(None);
    };
    let requires_output = true;
    let cache = StatementCache::new(conn);
    let artifact_present = artifact_fact(&cache, job_id, Some(&required_name))
        .await?
        .is_some();
    let turn = turn_facts_with(&cache, job_id).await?;
    let packet = match execution_id.as_deref() {
        Some(execution_id) => {
            crate::delegated_packets::find_by_result_job(conn, execution_id, job_id).await?
        }
        None => None,
    };
    // Work-turn filtering excludes refused launches, which do not make a job
    // turnless: this rule requires the absence of every turn row.
    let no_turn = {
        let mut rows = conn
            .query("SELECT 1 FROM turns WHERE job_id = ?1 LIMIT 1", (job_id,))
            .await?;
        rows.next().await?.is_none()
    };
    if turn.work_state.is_none() && !no_turn {
        return Ok(None);
    }
    if no_turn && !is_standalone_workflow && packet.is_none() {
        return Ok(None);
    }
    let output_abandoned = output_abandoned_fact(&cache, job_id).await?;
    // Turnless calls settle by their owed artifact, but only once every run is
    // inactive. An older live run must not be hidden by a newer terminal run.
    let detached = has_live_detached_batch(&cache, job_id).await?;
    let facts = if no_turn {
        if detached || has_active_run(&cache, job_id).await? {
            return Ok(None);
        }
        let run_status = latest_run_status_conn(conn, job_id).await?;
        let run_terminal = run_status
            .as_deref()
            .is_some_and(is_terminal_run_status_str);
        let unstarted_caller_gone = run_status.is_none() && caller_gone && packet.is_some();
        if !run_terminal && !unstarted_caller_gone {
            return Ok(None);
        }
        JobFacts {
            dag_ready: true,
            upstream_failed: false,
            live_turn: false,
            turn_failed: unstarted_caller_gone || !artifact_present,
            turn_complete: !unstarted_caller_gone && artifact_present,
            turn_truncated: false,
            checkpoint: CheckpointGate::None,
            resolution: Resolution::Pending,
            requires_output,
            artifact_present,
            output_abandoned,
            long_running: false,
            delivery: false,
        }
    } else {
        JobFacts {
            dag_ready: true,
            upstream_failed: false,
            live_turn: turn.live() || detached,
            turn_failed: matches!(turn.work_state, Some(TurnState::Failed)),
            turn_complete: matches!(turn.work_state, Some(TurnState::Complete)),
            turn_truncated: turn.work_truncated(),
            checkpoint: CheckpointGate::None,
            resolution: Resolution::Pending,
            requires_output,
            artifact_present,
            output_abandoned,
            long_running: false,
            delivery: false,
        }
    };
    let derived = derive_job_status(&facts);
    // Only write a packet-resolving terminal. A live turn (still running) or a
    // crash whose turn is interrupted derives non-terminal — leave the job
    // resumable so re-dispatch can replay, exactly as the sweep leaves a
    // node-backed crash resumable. `Blocked` (a completed turn owing an
    // unwritten output) is likewise left in place: the run had no artifact, so
    // the failure branches route through `fail_run` (turn Failed) instead.
    if !matches!(derived, JobStatus::Complete | JobStatus::Failed) || derived == current {
        return Ok(None);
    }
    check_reachable(&current, &derived, job_id);
    if no_turn && derived == JobStatus::Failed {
        let run = {
            let mut rows = conn.query(
                "SELECT id, status FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (job_id,),
            ).await?;
            rows.next()
                .await?
                .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?)))
                .transpose()?
        };
        if let Some((run_id, status)) = run {
            // Only fixed stored statuses enter this prose, never provider text.
            let cause = if status == "crashed" {
                "never started a turn; its run crashed"
            } else {
                "never started a turn; its run ended without its required result"
            };
            cairn_db::storage::record_run_failure_conn(conn, &run_id, None, cause, false).await?;
        }
    }
    write_job_status(conn, job_id, &current, &derived).await?;
    if let (Some(execution_id), Some(packet)) = (execution_id.as_deref(), packet.as_ref()) {
        crate::delegated_packets::update(
            conn,
            execution_id,
            &packet.id,
            &crate::delegated_packets::PacketChange {
                status: Some(if derived == JobStatus::Complete {
                    crate::models::DelegatedStatus::Completed
                } else {
                    crate::models::DelegatedStatus::Failed
                }),
                ..Default::default()
            },
        )
        .await?;
    }
    // A standalone workflow's terminal status must roll up into its OWN execution
    // + issue anchor. A delegated child's execution is recomputed by the resuming
    // caller's turn-end sweep instead; a standalone workflow has no caller, so
    // without this its anchor issue/execution would stay `running` forever after
    // the node terminalizes.
    if let (true, Some(execution_id)) = (is_standalone_workflow, execution_id.as_deref()) {
        recompute_execution_status_conn(conn, execution_id).await?;
        if let Some(issue_id) = execution_issue_id_conn(conn, execution_id).await? {
            recompute_issue_status_conn(conn, &issue_id).await?;
        }
    }
    Ok(Some(derived))
}

/// Recompute one job by id. Recipe-backed jobs route through their execution
/// sweep; standalone jobs write the direct liveness projection through this same
/// entry point so every caller has one answer to "what is this job's status?".
pub fn recompute_job(runtime: &WorkflowRuntime, job_id: &str) -> Result<(), String> {
    let owning_db = runtime.database(WorkflowOwner::Job(job_id))?;
    let db = owning_db.clone();
    let job_id_owned = job_id.to_string();
    let execution_id = run_advancement_db(async move {
        db.query_opt_text(
            "SELECT execution_id FROM jobs WHERE id = ?1",
            (job_id_owned,),
        )
        .await
        .map_err(|e| e.to_string())
    })?;

    if let Some(execution_id) = execution_id {
        return recompute_execution_jobs(runtime, &execution_id);
    }

    let db = owning_db;
    let job_id = job_id.to_string();
    let changed = run_advancement_db({
        let db = db.clone();
        let job_id = job_id.clone();
        async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                        .await?;
                    let current = rows
                        .next()
                        .await?
                        .ok_or_else(|| DbError::internal(format!("job not found: {job_id}")))?
                        .text(0)?
                        .parse::<JobStatus>()
                        .map_err(DbError::internal)?;
                    let derived = recompute_job_status_conn(conn, &job_id).await?;
                    if current == derived {
                        return Ok(false);
                    }
                    check_reachable(&current, &derived, &job_id);
                    write_job_status(conn, &job_id, &current, &derived).await?;
                    Ok(true)
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    if changed {
        let payload = run_advancement_db({
            let db = db.clone();
            let job_id = job_id.clone();
            async move {
                Ok::<_, String>(
                    cairn_db::changes::job_db_change_for_id(&db, &job_id, "update").await,
                )
            }
        })?;
        let _ = runtime.emitter.emit("db-change", payload);
    }
    Ok(())
}

/// Owning-db wrapper around [`reduce_delegated_child_job_conn`] for the turn-end
/// callers that hold an `Orchestrator` + `job_id`. Emits a coarse `jobs`/
/// `executions` change on a write so the workflow monitoring panel's spinner
/// clears. Node-backed / non-terminal cases are a cheap no-op.
pub fn reduce_delegated_child_job(
    runtime: &WorkflowRuntime,
    job_id: &str,
) -> Result<Option<JobStatus>, String> {
    let db = runtime.database(WorkflowOwner::Job(job_id))?;
    let job_id_owned = job_id.to_string();
    let (derived, changes) = run_advancement_db(async move {
        let derived = db
            .write(|conn| {
                let job_id = job_id_owned.clone();
                Box::pin(async move { reduce_delegated_child_job_conn(conn, &job_id).await })
            })
            .await
            .map_err(|e| e.to_string())?;
        let mut changes = Vec::new();
        if derived.is_some() {
            changes
                .push(cairn_db::changes::job_db_change_for_id(&db, &job_id_owned, "update").await);
            if let Some(scope) = cairn_db::changes::load_job_scope(&db, &job_id_owned).await {
                if let Some(execution_id) = scope.execution_id.as_deref() {
                    changes.push(cairn_db::changes::execution_db_change_ids(
                        "update",
                        execution_id,
                        scope.issue_id.as_deref(),
                        &scope.project_id,
                    ));
                }
            }
        }
        Ok::<_, String>((derived, changes))
    })?;
    for change in changes {
        let _ = runtime.emitter.emit("db-change", change);
    }
    Ok(derived)
}

/// Startup safety net for the CAIRN-2559 stuck shape: a node-less delegated
/// child with a turn that finalized its run but whose job status was never
/// terminalized — run terminal, job `running`, caller `blocked`. The forward fix
/// (reduce at finalize) prevents this going forward, but a host that crashed
/// under the old code is left holding it, and `redispatch_crashed_workflows`
/// only re-spawns workflows whose latest run is NON-terminal, so it never
/// revisits this shape. For each stuck child, reduce its status from its
/// turn+artifact and — if that terminalized it — fire the resume gate so the
/// durably suspended caller wakes. Idempotent and self-gating: reduce no-ops
/// once terminal, and resume no-ops when there is no suspended parent to wake.
/// Best-effort over EVERY open database (local + team replicas): a team-owned
/// workflow/call writes its job, run, turns, artifacts, and execution snapshot
/// into the team's replica (the forward paths route through
/// `owning_db_for_job(parent_job_id)`), so a local-only scan would miss a stuck
/// team child entirely. `reduce`/`resume` already route by job id, so only the
/// candidate discovery has to fan out across databases. Errors are logged, never
/// fatal. Turnless packet calls belong to the host's liveness-guarded sweep
/// and restart reduction, not this parked-parent recovery path.
pub async fn heal_stuck_delegated_children(runtime: &WorkflowRuntime) {
    // A job lives in exactly one database, so fan the candidate scan out across
    // every open replica and route the repair per job id.
    let mut stuck: Vec<String> = Vec::new();
    for db in runtime.host.databases().await {
        match db
            .read(|conn| {
                Box::pin(async move {
                    // Scope to the genuine hang: a node-less child whose latest
                    // run is terminal and either
                    // - whose parent is durably suspended on the resume gate —
                    //   its `current_turn_id` is the yielded dependency anchor
                    //   (current shape) or a pending successor written by an
                    //   older build; or
                    // - that is packet-less (a `create_child_task` sub-agent):
                    //   nobody waits on it, but with its run over no later turn
                    //   end will ever settle it.
                    // This deliberately excludes a packet-backed child whose
                    // caller already moved on (e.g. a fast call resolved inline),
                    // which needs no wake.
                    let mut rows = conn
                        .query(
                            "SELECT j.id, j.execution_id, EXISTS (
                                   SELECT 1 FROM jobs pj
                                   JOIN turns pt ON pt.id = pj.current_turn_id
                                   WHERE pj.id = j.parent_job_id
                                     AND (
                                       (pt.state = 'yielded' AND pt.yield_reason = 'dependency_wait')
                                       OR (pt.state = 'pending' AND pt.start_reason = 'dependency_unblock')
                                     )
                               )
                             FROM jobs j
                             WHERE j.parent_job_id IS NOT NULL
                               AND j.recipe_node_id IS NULL
                               AND j.status IN ('running', 'pending', 'blocked')
                               AND EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id)
                               AND EXISTS (
                                   SELECT 1 FROM runs r
                                   WHERE r.job_id = j.id
                                     AND r.status IN ('exited', 'failed', 'crashed')
                                     AND r.id = (
                                         SELECT id FROM runs
                                         WHERE job_id = j.id
                                         ORDER BY created_at DESC, rowid DESC LIMIT 1
                                     )
                               )",
                            (),
                        )
                        .await?;
                    let mut candidates = Vec::new();
                    while let Some(row) = rows.next().await? {
                        candidates.push((row.text(0)?, row.opt_text(1)?, row.i64(2)? != 0));
                    }
                    drop(rows);
                    let mut out = Vec::new();
                    for (job_id, execution_id, parent_parked) in candidates {
                        let packet_less = match execution_id.as_deref() {
                            Some(execution_id) => {
                                crate::delegated_packets::find_by_result_job(
                                    conn,
                                    execution_id,
                                    &job_id,
                                )
                                .await?
                                .is_none()
                            }
                            None => true,
                        };
                        if parent_parked || packet_less {
                            out.push(job_id);
                        }
                    }
                    Ok(out)
                })
            })
            .await
        {
            Ok(mut ids) => stuck.append(&mut ids),
            Err(e) => {
                log::warn!(
                    "heal_stuck_delegated_children: candidate scan failed on a database: {e}"
                )
            }
        }
    }
    if stuck.is_empty() {
        return;
    }
    let mut healed = 0usize;
    for job_id in stuck {
        match reduce_delegated_child_job(runtime, &job_id) {
            Ok(Some(status)) => {
                healed += 1;
                if let Err(e) = runtime
                    .host
                    .resume_parent(&job_id, crate::runtime::ParentResume::Live)
                {
                    log::warn!(
                        "heal: resume after terminalizing stuck child {job_id} as {status} failed: {e}"
                    );
                }
            }
            Ok(None) => {}
            Err(e) => log::warn!("heal: reduce of stuck delegated child {job_id} failed: {e}"),
        }
    }
    if healed > 0 {
        log::info!("Healed {healed} stuck node-less delegated child job(s) on startup");
    }
}

/// Release parents left parked on delegated children that have all finished.
///
/// The backstop for every resume edge: a parent whose head turn is yielded on
/// `dependency_wait`, whose blocking packets of one origin anchored to that turn
/// all name a child job that is terminal, has nothing left to wait for, yet a parked parent declines
/// steering, so nothing else can wake it. Each is resumed in Repair mode
/// through one of its children; the resume's sibling gate and exact-anchor
/// claim make a repeat, or a race with a live resume, deliver once. Fans out
/// over every open database. Returns how many parents it asked to resume.
pub async fn heal_parked_parents(runtime: &WorkflowRuntime) -> usize {
    let mut parked: Vec<(String, String)> = Vec::new();
    for db in runtime.host.databases().await {
        let scan = db
            .read(|conn| {
                Box::pin(async move {
                    // Grouped as the resume gate groups siblings: the parent,
                    // its anchor, and the packet's origin, over blocking
                    // packets only. A background packet shares the anchor but
                    // nobody is parked on it, and a Repair resume through one
                    // returns at once, so it must be neither chosen nor waited on.
                    let mut rows = conn
                        .query(
                            "SELECT pj.id, MIN(p.result_artifact_job_id)
                             FROM jobs pj
                             JOIN turns pt ON pt.id = pj.current_turn_id
                             JOIN delegated_packets p
                               ON p.execution_id = pj.execution_id
                              AND p.parent_job_id = pj.id AND p.parent_turn_id = pt.id
                             LEFT JOIN jobs cj ON cj.id = p.result_artifact_job_id
                             WHERE pj.status IN ('pending', 'running', 'blocked', 'idle')
                               AND pt.state = 'yielded' AND pt.yield_reason = 'dependency_wait'
                               AND COALESCE(json_extract(p.spec, '$.background'), 0) = 0
                             GROUP BY pj.id, json_extract(p.spec, '$.origin')
                             HAVING SUM(CASE WHEN cj.status IN ('complete', 'failed', 'cancelled')
                                             THEN 0 ELSE 1 END) = 0",
                            (),
                        )
                        .await?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next().await? {
                        out.push((row.text(0)?, row.text(1)?));
                    }
                    Ok(out)
                })
            })
            .await;
        match scan {
            Ok(mut found) => parked.append(&mut found),
            Err(error) => log::warn!("heal_parked_parents: candidate scan failed: {error}"),
        }
    }
    for (parent_job_id, child_job_id) in &parked {
        log::info!(
            "Parent {parent_job_id} is parked on delegated children that have all finished; resuming it through {child_job_id}"
        );
        if let Err(error) = runtime
            .host
            .resume_parent(child_job_id, crate::runtime::ParentResume::Repair)
        {
            log::warn!("heal: resume of parked parent {parent_job_id} failed: {error}");
        }
    }
    parked.len()
}

/// Settle only canonical, started work with positively impossible pending
/// descendants. Already-projected failures are historical repair; failure facts
/// not yet projected stay live so neither a sweep nor a restart can silence them.
/// Eligibility and projection share the owning write transaction.
pub async fn heal_failed_dependencies_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    claimed_launch_job_ids: &HashSet<String>,
) -> DbResult<RecomputeOutcome> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT 1 FROM executions e WHERE e.id = ?1 AND e.started_at IS NOT NULL
             AND e.lifecycle = 'canonical' AND ",
                cairn_db::live_execution_sql!(),
                " AND NOT (",
                cairn_db::gated_unreleased_sql!(),
                ")"
            ),
            (execution_id,),
        )
        .await?;
    if rows.next().await?.is_none() {
        return Ok(RecomputeOutcome::default());
    }
    let Some(snapshot) = load_projectable_snapshot_conn(conn, execution_id).await? else {
        return Ok(RecomputeOutcome::default());
    };
    let failure =
        dependency_failure_analysis_conn(conn, execution_id, &snapshot, claimed_launch_job_ids)
            .await?;
    let jobs = load_sweep_jobs(conn, execution_id).await?;
    if !jobs.iter().any(|job| {
        job.status == JobStatus::Pending
            && job
                .recipe_node_id
                .as_ref()
                .is_some_and(|id| failure.impossible_nodes.contains(id))
    }) {
        return Ok(RecomputeOutcome::default());
    }
    let cause = if failure.has_unprojected_failure {
        ProjectionCause::Live
    } else {
        ProjectionCause::QuietRepair
    };
    project_execution_jobs_conn(
        conn,
        execution_id,
        claimed_launch_job_ids,
        &HashSet::new(),
        cause,
        TransactionShare::Shared,
    )
    .await
}

/// A bounded jobs-index scan on each owning database. Snapshot reads happen
/// only after candidate discovery, and each candidate is rechecked under write.
/// Keyset pages let stale conservative candidates coexist with later repairs.
pub async fn heal_failed_dependencies(runtime: &WorkflowRuntime) {
    const PAGE_SIZE: u32 = 32;
    const MAX_PAGES: usize = 8;
    static CURSORS: std::sync::OnceLock<std::sync::Mutex<HashMap<std::path::PathBuf, String>>> =
        std::sync::OnceLock::new();
    let cursors = CURSORS.get_or_init(Default::default);
    let claimed = runtime.host.claimed_launch_job_ids();
    for db in runtime.host.databases().await {
        let key = db.path().to_path_buf();
        let mut after = cursors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned()
            .unwrap_or_default();
        for _ in 0..MAX_PAGES {
            let candidates =
                match cairn_db::storage::failed_dependency_candidates(&db, &after, PAGE_SIZE).await
                {
                    Ok(ids) => ids,
                    Err(error) => {
                        log::warn!("Failed-dependency candidate scan failed: {error}");
                        break;
                    }
                };
            if candidates.is_empty() {
                after.clear();
                break;
            }
            let full_page = candidates.len() == PAGE_SIZE as usize;
            for execution_id in candidates {
                after = execution_id.clone();
                // A repair sweep with its own projection cause: it waits its
                // turn behind the execution's live sweeps rather than racing
                // them, and is released before it publishes.
                let turn = runtime
                    .sweeps
                    .enter(db.path(), &execution_id, super::Admission::Serialize)
                    .await;
                let result = db
                    .write(|conn| {
                        let execution_id = execution_id.clone();
                        let claimed = claimed.clone();
                        Box::pin(async move {
                            heal_failed_dependencies_conn(conn, &execution_id, &claimed).await
                        })
                    })
                    .await;
                drop(turn);
                match result {
                    Ok(outcome) => {
                        // Historical repairs carry only invalidation. A live
                        // failure caught before projection needs normal delivery.
                        if let Err(error) =
                            publish_recompute_outcome(runtime, &execution_id, outcome)
                        {
                            log::warn!("Could not publish settlement of {execution_id}: {error}");
                        }
                    }
                    Err(error) => log::warn!("Could not heal {execution_id}: {error}"),
                }
            }
            if !full_page {
                after.clear();
                break;
            }
        }
        cursors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, after);
    }
}

/// The single entry point every former decider calls: run the execution sweep in
/// a write transaction, then emit the follow-on effects keyed by each derived edge.
///
/// Concurrent callers for one execution are admitted by
/// [`super::ExecutionSweeps`]: at most one sweep runs and one waits, and every
/// other caller returns once the waiting sweep, which began after it arrived,
/// has committed and been published.
pub fn recompute_execution_jobs(
    runtime: &WorkflowRuntime,
    execution_id: &str,
) -> Result<(), String> {
    sweep_execution_jobs(runtime, execution_id, HashSet::new()).map(|_| ())
}

/// Sweep every execution whose last sweep failed or was cancelled. A failed
/// sweep rolls back and publishes nothing, so when it was its execution's last
/// event nothing else would sweep that execution again before a restart.
///
/// The debt is listed, not taken: only a sweep that commits after the debt's
/// newest caller clears it, so a repair that fails anywhere, before reaching
/// the gate included, leaves it for the next pass. Run by the repair loop
/// beside the process sweep, one pass at a time, which also logs the gate's
/// activity. A pass repairs its owed executions one after another, so one
/// whose repair waits behind a long queue at its gate, or on write retries,
/// delays the repair of the others past the loop's 30 seconds.
pub fn repair_owed_sweeps(runtime: &WorkflowRuntime) -> usize {
    runtime.sweeps.report();
    let owed = runtime.sweeps.owed_executions();
    for execution_id in &owed {
        if let Err(error) = recompute_execution_jobs(runtime, execution_id) {
            log::warn!("Repair sweep of {execution_id} failed: {error}");
        }
    }
    owed.len()
}

/// Take a turn at `execution_id`'s sweep on `db` from synchronous code. See
/// [`super::ExecutionSweeps::enter`].
pub(super) fn enter_sweep(
    runtime: &WorkflowRuntime,
    db: &LocalDb,
    execution_id: &str,
    admission: super::Admission,
) -> Result<Option<super::sweep_gate::SweepGuard>, String> {
    let sweeps = runtime.sweeps.clone();
    let path = db.path().to_path_buf();
    let execution_id = execution_id.to_owned();
    run_advancement_db(async move { Ok(sweeps.enter(&path, &execution_id, admission).await) })
}

/// Boot repair for stranded work: sweep `execution_id` once, settling the jobs
/// in `settle_job_ids` (see [`sweep_execution_jobs_conn`]) while every other job
/// derives as usual, and return the status changes. Settled changes carry
/// [`ChangeCause::Repaired`]: they announce nothing and advance nothing.
///
/// A parent still parked on a settled job is woken here, in
/// [`crate::runtime::ParentResume::Repair`] mode, on the caller's thread, and
/// publishing does not also dispatch that resume. Boot repair holds no launch
/// lock, so the resume can run inline, and every repaired result has reached its
/// parent, led by its delayed-delivery notice, before this returns. The caller
/// does not resume the parent itself.
pub fn settle_stranded_jobs(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    settle_job_ids: &HashSet<String>,
) -> Result<Vec<JobStatusChange>, String> {
    let changes = sweep_execution_jobs(runtime, execution_id, settle_job_ids.clone())?;
    for change in changes
        .iter()
        .filter(|change| settle_job_ids.contains(&change.job_id))
    {
        if let Some(mode) = change.parent_resume() {
            if let Err(error) = runtime.host.resume_parent(&change.job_id, mode) {
                log::warn!(
                    "Repair delivery for stranded job {} failed: {error}",
                    change.job_id
                );
            }
        }
    }
    Ok(changes)
}

/// The one effect path for an execution sweep: write the projection in a
/// transaction, publish it, and advance the DAG on an announced completion.
/// Jobs in `settle_job_ids` are settled, and their parents are resumed by
/// [`settle_stranded_jobs`], not by the publish.
fn sweep_execution_jobs(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    settle_job_ids: HashSet<String>,
) -> Result<Vec<JobStatusChange>, String> {
    let execution_id_owned = execution_id.to_string();
    let db = runtime.database(WorkflowOwner::Execution(&execution_id_owned))?;
    // A settle set is this caller's own parameter, so its sweep cannot be
    // answered by anyone else's.
    let admission = if settle_job_ids.is_empty() {
        super::Admission::Coalesce
    } else {
        super::Admission::Serialize
    };
    let Some(turn) = enter_sweep(runtime, &db, execution_id, admission)? else {
        // Covered: a sweep that began after this call arrived has committed
        // and published every change this caller's facts imply.
        return Ok(Vec::new());
    };
    // Read once admitted, so the claims are current when the sweep begins.
    let claimed_launch_job_ids = runtime.host.claimed_launch_job_ids();
    let settling = settle_job_ids.clone();
    let outcome = run_advancement_db(async move {
        db.write(|conn| {
            let execution_id = execution_id_owned.clone();
            let claimed_launch_job_ids = claimed_launch_job_ids.clone();
            let settle_job_ids = settling.clone();
            Box::pin(async move {
                project_execution_jobs_conn(
                    conn,
                    &execution_id,
                    &claimed_launch_job_ids,
                    &settle_job_ids,
                    ProjectionCause::Live,
                    TransactionShare::Alone,
                )
                .await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })?;

    // Released before publishing: publishing can recompute this execution
    // again, and must not wait on its own turn.
    let completion = turn.committed();
    let changes = publish_outcome(runtime, execution_id, outcome, &settle_job_ids);
    runtime.host.execution_swept(execution_id);
    completion.published();
    changes
}

/// Publish only after the owning transaction has committed all projections.
/// Failure writers use this same path without opening a second write window.
pub(super) fn publish_recompute_outcome(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    outcome: RecomputeOutcome,
) -> Result<Vec<JobStatusChange>, String> {
    publish_outcome(runtime, execution_id, outcome, &HashSet::new())
}

/// [`publish_recompute_outcome`], leaving the parent resume of each job in
/// `resumed_by_caller` to the caller.
fn publish_outcome(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    outcome: RecomputeOutcome,
    resumed_by_caller: &HashSet<String>,
) -> Result<Vec<JobStatusChange>, String> {
    if outcome.changes.is_empty() && outcome.newly_terminal_issue_ids.is_empty() {
        return Ok(outcome.changes);
    }

    runtime.host.projection_changed(execution_id, &outcome);
    for change in &outcome.changes {
        if resumed_by_caller.contains(&change.job_id) {
            continue;
        }
        if let Some(mode) = change.parent_resume() {
            dispatch_parent_resume(runtime, &change.job_id, mode);
        }
    }
    let advance = outcome
        .changes
        .iter()
        .any(|change| change.is_announced() && change.to == JobStatus::Complete);

    // Any terminal job in the sweep can unblock downstream DAG work; fire one
    // AdvanceDag for the execution (reduce_dag is idempotent). A settlement
    // onto a resolved issue never does: its downstream is settling in the same
    // sweep, and nothing on a resolved issue may be claimed.
    if advance {
        let runtime = runtime.clone();
        let execution_id = execution_id.to_owned();
        if let Err(error) =
            run_advancement_db(async move { runtime.enqueue_advance(&execution_id).await })
        {
            log::error!("Failed to enqueue advance_dag outbox entry: {error}");
        }
    }

    Ok(outcome.changes)
}

/// Wake the parent of a delegated child this sweep settled, on its own thread.
///
/// Every settlement passes through here, not only the turn ends that also
/// resume explicitly: a boot reproject, a sweep. A stranded-job repair is the
/// one exception: [`settle_stranded_jobs`] resumes inline instead. Off the
/// caller's thread because the resume may launch the parent's next turn, and a
/// recompute can run under locks that launch would also take. The resume's
/// anchor claim makes a race with an explicit resume deliver once.
fn dispatch_parent_resume(
    runtime: &WorkflowRuntime,
    job_id: &str,
    mode: crate::runtime::ParentResume,
) {
    let runtime = runtime.clone();
    let thread_job_id = job_id.to_string();
    let spawned = std::thread::Builder::new()
        .name("settled-child-resume".to_string())
        .spawn(move || {
            if let Err(error) = runtime.host.resume_parent(&thread_job_id, mode) {
                log::warn!("Failed to resume the parent of settled job {thread_job_id}: {error}");
            }
        });
    if let Err(error) = spawned {
        log::error!("Could not resume the parent of settled job {job_id}: {error}");
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn artifact_fact_for_test(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    required_name: Option<&str>,
) -> DbResult<Option<bool>> {
    artifact_fact(&StatementCache::new(conn), job_id, required_name).await
}

#[cfg(test)]
mod gate_tests {
    use super::*;
    use crate::models::{AgentNodeConfig, ConfirmPolicy, NodePosition, SchemaConfig};

    fn agent_node(output_schema: Option<SchemaConfig>) -> RecipeNode {
        RecipeNode {
            id: "n".to_string(),
            node_type: RecipeNodeType::Agent,
            name: "Agent".to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: Some(AgentNodeConfig {
                rounds: None,
                agent_config_id: Some("planner".to_string()),
                models: None,
                constraints: Default::default(),
                output_schema,
                git_config: None,
            }),
            action_config: None,
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    #[test]
    fn a_job_ending_from_any_live_status_frees_capacity() {
        use JobStatus::*;
        for from in [Pending, Running, Blocked, Idle] {
            for to in [Complete, Failed, Cancelled] {
                assert!(frees_capacity(&from, &to), "{from} -> {to}");
            }
        }
        assert!(frees_capacity(&Running, &Blocked), "leaving the fleet");
        assert!(!frees_capacity(&Blocked, &Idle), "still an open child");
        assert!(!frees_capacity(&Failed, &Cancelled), "already ended");
        assert!(
            !frees_capacity(&Blocked, &Running),
            "a resume frees nothing"
        );
    }

    /// cairn/4634: a warm process is session availability, not work, past a
    /// turn the watchdog or the provider cut off, exactly as past a completed
    /// one. An operator's interrupt still reads as resumable, so a warm run
    /// keeps it Running through the resume gap.
    #[test]
    fn a_truncated_turn_is_settled_so_a_warm_run_does_not_pin_it_running() {
        for reason in [
            crate::models::TurnEndReason::WatchdogRecovery,
            crate::models::TurnEndReason::ProviderInterrupt,
        ] {
            let turn = TurnFacts {
                work_state: Some(TurnState::Interrupted),
                work_end_reason: Some(reason),
                ..Default::default()
            };
            assert!(turn.latest_turn_settled());
            assert!(!turn.work_live(true));
            assert!(turn.work_truncated());
        }
        // Until the recovery that cut it off decides, the cut turn is the
        // job's live work, whatever its run.
        let claimed = TurnFacts {
            work_state: Some(TurnState::Interrupted),
            work_end_reason: Some(crate::models::TurnEndReason::WatchdogRecovery),
            awaiting_watchdog_recovery: true,
            ..Default::default()
        };
        assert!(claimed.live());
        assert!(claimed.work_live(false));
        // A claim whose runner restarted, handed to the restart resume, reads
        // as a restart cut: owed a continuation, so neither settled nor
        // truncated, and not live work either.
        let handed_over = TurnFacts {
            work_state: Some(TurnState::Interrupted),
            work_end_reason: Some(crate::models::TurnEndReason::WatchdogRecovery),
            restart_resume_owed: true,
            ..Default::default()
        };
        assert!(!handed_over.latest_turn_settled());
        assert!(!handed_over.work_truncated());
        assert!(!handed_over.live());
        assert!(!handed_over.work_live(false));
        let stopped = TurnFacts {
            work_state: Some(TurnState::Interrupted),
            work_end_reason: Some(crate::models::TurnEndReason::UserStop),
            ..Default::default()
        };
        assert!(!stopped.latest_turn_settled());
        assert!(stopped.work_live(true));
    }

    #[test]
    fn provider_yield_is_live_work_without_an_authoritative_outcome() {
        let turn = TurnFacts {
            work_state: Some(TurnState::Yielded),
            ..Default::default()
        };
        assert!(!turn.latest_turn_settled());
        for active_run in [false, true] {
            let facts = JobFacts {
                dag_ready: true,
                upstream_failed: false,
                live_turn: turn.work_live(active_run),
                turn_failed: matches!(turn.work_state, Some(TurnState::Failed)),
                turn_complete: matches!(turn.work_state, Some(TurnState::Complete)),
                turn_truncated: turn.work_truncated(),
                checkpoint: CheckpointGate::None,
                resolution: Resolution::Confirmed,
                requires_output: true,
                artifact_present: true,
                output_abandoned: false,
                long_running: false,
                delivery: false,
            };
            assert_eq!(derive_job_status(&facts), JobStatus::Running);
        }
    }

    #[test]
    fn top_level_terminal_job_fires_job_ended() {
        let change = JobStatusChange {
            job_id: "job-1".to_string(),
            from: JobStatus::Running,
            to: JobStatus::Complete,
            issue_id: Some("issue-1".to_string()),
            project_id: "project-1".to_string(),
            parent_job_id: None,
            parent_tool_use_id: None,
            blocked_reason: None,
            cause: ChangeCause::Derived,
        };

        assert!(change.fires_job_ended());
    }

    #[test]
    fn delegated_child_terminal_job_does_not_fire_job_ended() {
        let change = JobStatusChange {
            job_id: "job-1".to_string(),
            from: JobStatus::Running,
            to: JobStatus::Complete,
            issue_id: Some("issue-1".to_string()),
            project_id: "project-1".to_string(),
            parent_job_id: Some("parent-1".to_string()),
            parent_tool_use_id: None,
            blocked_reason: None,
            cause: ChangeCause::Derived,
        };

        assert!(!change.fires_job_ended());
    }

    /// A completed turn and a watchdog- or provider-truncated one owe their
    /// output alike, and neither announces the block. The truncated case once
    /// fell outside a hand-written copy of the rule and emitted "blocked
    /// waiting for approval" for a job nobody could approve.
    #[test]
    fn missing_output_block_does_not_emit_lifecycle_message() {
        let owed = |turn_complete: bool, turn_truncated: bool| JobFacts {
            dag_ready: true,
            upstream_failed: false,
            live_turn: false,
            turn_failed: false,
            turn_complete,
            turn_truncated,
            checkpoint: CheckpointGate::None,
            resolution: Resolution::Pending,
            requires_output: true,
            artifact_present: false,
            output_abandoned: false,
            long_running: false,
            delivery: false,
        };
        for (case, facts) in [
            ("complete", owed(true, false)),
            ("truncated", owed(false, true)),
        ] {
            let derived = derive_job_status(&facts);
            assert_eq!(derived, JobStatus::Blocked, "{case}");
            let blocked_reason = missing_output_reason(&derived, &facts, Some("create-pr"));
            let change = JobStatusChange {
                job_id: "job-1".to_string(),
                from: JobStatus::Running,
                to: derived,
                issue_id: Some("issue-1".to_string()),
                project_id: "project-1".to_string(),
                parent_job_id: None,
                parent_tool_use_id: None,
                blocked_reason,
                cause: ChangeCause::Derived,
            };
            assert!(!change.emits_blocked_lifecycle_message(), "{case}");
        }
    }

    #[test]
    fn approval_block_still_emits_lifecycle_message() {
        let change = JobStatusChange {
            job_id: "job-1".to_string(),
            from: JobStatus::Running,
            to: JobStatus::Blocked,
            issue_id: Some("issue-1".to_string()),
            project_id: "project-1".to_string(),
            parent_job_id: None,
            parent_tool_use_id: None,
            blocked_reason: None,
            cause: ChangeCause::Derived,
        };

        assert!(change.emits_blocked_lifecycle_message());
    }

    // The gate is now driven by the resolved terminal (context-out) target's
    // confirm policy, not an inline node schema. A `pr` target is already forced
    // to Auto by the resolver, so a PR-feeding node arrives here as `Auto`.
    #[test]
    fn user_policy_is_confirm_gate() {
        let node = agent_node(None);
        assert_eq!(
            gate_for(Some(&node), Some(ConfirmPolicy::User)),
            CheckpointGate::ConfirmGate
        );
    }

    #[test]
    fn auto_policy_is_no_gate() {
        let node = agent_node(None);
        assert_eq!(
            gate_for(Some(&node), Some(ConfirmPolicy::Auto)),
            CheckpointGate::None
        );
    }

    #[test]
    fn checkpoint_node_is_command_gate() {
        let node = RecipeNode {
            id: "c".to_string(),
            node_type: RecipeNodeType::Checkpoint,
            name: "Check".to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: None,
            action_config: None,
            checkpoint_config: Some(crate::models::CheckpointNodeConfig {
                command: Some("bun run ci".to_string()),
                prompt: None,
            }),
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        };
        // A checkpoint node is a command gate regardless of confirm policy.
        assert_eq!(gate_for(Some(&node), None), CheckpointGate::Command);
    }
}

#[cfg(test)]
mod turnless_settlement_tests {
    use super::*;

    #[tokio::test]
    async fn packet_calls_settle_atomically_only_after_work_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("calls.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','r','p','running',1,1,'{}');
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at)
               VALUES('parent','p','e','idle',1,1);",
        )
        .await
        .unwrap();
        // One migrated DB, no repository or process fixture. Each case gets its
        // own child and packet so the assertions also exercise replay.
        for (index, runs, turn, artifact, caller_gone, expected) in [
            (
                0,
                vec!["crashed"],
                None,
                false,
                false,
                Some(JobStatus::Failed),
            ),
            (
                1,
                vec!["crashed"],
                None,
                true,
                false,
                Some(JobStatus::Complete),
            ),
            (
                2,
                vec!["exited"],
                None,
                false,
                false,
                Some(JobStatus::Failed),
            ),
            (3, vec![], None, false, false, None),
            (4, vec![], None, false, true, Some(JobStatus::Failed)),
            (10, vec![], None, true, true, Some(JobStatus::Failed)),
            (
                11,
                vec!["crashed"],
                None,
                false,
                false,
                Some(JobStatus::Failed),
            ),
            (5, vec!["live", "crashed"], None, true, true, None),
            (6, vec!["starting", "exited"], None, false, true, None),
            (
                8,
                vec!["crashed"],
                Some(("initial", "interrupted")),
                true,
                true,
                None,
            ),
            (
                9,
                vec!["live"],
                Some(("initial", "complete")),
                true,
                false,
                Some(JobStatus::Complete),
            ),
        ] {
            let job = format!("child-{index}");
            let packet_id = format!("packet-{index}");
            let packet: crate::models::DelegatedWorkPacket =
                serde_json::from_value(serde_json::json!({
                    "id": packet_id, "parentJobId": "parent", "origin": "task_tool",
                    "title": "Call", "agentConfigId": "Explore", "ownership": {"cwd": "/tmp"},
                    "outputContract": {"schemaType": "return"}, "status": "running",
                    "resultArtifactJobId": job, "createdAt": 1
                }))
                .unwrap();
            db.write(move |conn| {
                let job = job.clone();
                let packet = packet.clone();
                let runs = runs.clone();
                let expected = expected.clone();
                Box::pin(async move {
                    conn.execute("INSERT INTO jobs(id,project_id,execution_id,parent_job_id,status,created_at,updated_at)
                        VALUES(?1,'p','e','parent','running',1,1)", (job.as_str(),)).await?;
                    crate::delegated_packets::insert(conn, "e", &packet).await?;
                    for (n, status) in runs.iter().enumerate() {
                        conn.execute("INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES(?1,?2,?3,?4,1)",
                            params![format!("{job}-run-{n}"), job.as_str(), *status, n as i64]).await?;
                    }
                    if index == 11 {
                        conn.execute("UPDATE runs SET error_message='original cause' WHERE job_id=?1", (job.as_str(),)).await?;
                    }
                    if let Some((reason, state)) = turn {
                        conn.execute("INSERT INTO turns(id,job_id,state,start_reason,sequence,created_at,updated_at,session_id)
                            VALUES(?1,?2,?3,?4,1,1,1,?2)", params![format!("{job}-turn"), job.as_str(), state, reason]).await?;
                    }
                    if artifact {
                        conn.execute("INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,version,confirmed,created_at,updated_at)
                            VALUES(?1,?2,'return','return','{}',1,1,1,1)", params![format!("{job}-artifact"), job.as_str()]).await?;
                    }
                    assert_eq!(reduce_delegated_child_job_with_caller_gone_conn(conn, &job, caller_gone).await?, expected, "case {index}");
                    let stored = crate::delegated_packets::find_by_result_job(conn, "e", &job).await?.unwrap();
                    let expected_packet = match expected {
                        Some(JobStatus::Complete) => crate::models::DelegatedStatus::Completed,
                        Some(JobStatus::Failed) => crate::models::DelegatedStatus::Failed,
                        _ => crate::models::DelegatedStatus::Running,
                    };
                    assert_eq!(stored.status, expected_packet, "packet case {index}");
                    let mut rows = conn.query("SELECT status FROM jobs WHERE id=?1", (job.as_str(),)).await?;
                    let status = rows.next().await?.unwrap().text(0)?;
                    assert_eq!(status, expected.as_ref().map(ToString::to_string).unwrap_or_else(|| "running".into()), "job case {index}");
                    drop(rows);
                    if index == 0 || index == 11 {
                        let mut rows = conn.query("SELECT error_message FROM runs WHERE job_id=?1", (job.as_str(),)).await?;
                        assert_eq!(rows.next().await?.unwrap().text(0)?, if index == 11 { "original cause" } else { "never started a turn; its run crashed" });
                    }
                    assert_eq!(reduce_delegated_child_job_with_caller_gone_conn(conn, &job, caller_gone).await?, None, "replay case {index}");
                    Ok(())
                })
            }).await.unwrap();
        }
    }
}

#[cfg(test)]
mod turn_facts_tests {
    use super::*;
    use cairn_db::job_head::{WorkHead, WORK_HEAD_WALK_LIMIT};

    /// The timestamp-ordered form the facts were read with before the job's
    /// pointer became their authority. A job whose pointer was never set must
    /// still read identically.
    fn per_column_sql() -> String {
        format!(
            "SELECT
               (SELECT state FROM turns
                WHERE job_id = ?1 AND NOT {UNSERVED_LAUNCH}
                ORDER BY created_at DESC, sequence DESC LIMIT 1),
               (SELECT state FROM turns
                WHERE job_id = ?1 AND state IN ('complete', 'failed')
                ORDER BY created_at DESC, sequence DESC LIMIT 1),
               EXISTS (
                 SELECT 1 FROM jobs j JOIN turns t ON t.id=j.current_turn_id AND t.job_id=j.id
                 WHERE j.id=?1 AND t.state='yielded' AND t.yield_reason='provider_limit'
               ),
               (SELECT end_reason FROM turns
                WHERE job_id = ?1 AND NOT {UNSERVED_LAUNCH}
                ORDER BY created_at DESC, sequence DESC LIMIT 1),
               (SELECT COALESCE(ended_at, updated_at) FROM turns
                WHERE job_id = ?1 AND NOT {UNSERVED_LAUNCH}
                ORDER BY created_at DESC, sequence DESC LIMIT 1)"
        )
    }

    /// What the pre-pointer form read for `job`, with the work turn either as
    /// it chose it or replaced by `head`.
    async fn expected_facts(
        conn: &cairn_db::storage::TrackedConnection,
        job: &str,
        head: Option<Option<&str>>,
    ) -> DbResult<TurnFacts> {
        let mut rows = conn.query(&per_column_sql(), (job,)).await?;
        let row = rows
            .next()
            .await?
            .expect("the old form always yields a row");
        let legacy_work = row.opt_text(0)?.map(|state| WorkHead {
            id: String::new(),
            state,
            end_reason: None,
            ended: None,
        });
        let legacy_work = match (legacy_work, row.opt_text(3)?, row.opt_i64(4)?) {
            (Some(work), end_reason, ended) => Some(WorkHead {
                end_reason,
                ended,
                ..work
            }),
            (None, _, _) => None,
        };
        let outcome = row.opt_text(1)?;
        let held = row.i64(2)? != 0;
        drop(rows);
        let work = match head {
            None => legacy_work,
            Some(None) => None,
            Some(Some(id)) => {
                let mut rows = conn
                    .query(
                        "SELECT state, end_reason, COALESCE(ended_at, updated_at) FROM turns WHERE id = ?1",
                        (id,),
                    )
                    .await?;
                let row = rows.next().await?.expect("the expected head exists");
                Some(WorkHead {
                    id: id.to_string(),
                    state: row.text(0)?,
                    end_reason: row.opt_text(1)?,
                    ended: row.opt_i64(2)?,
                })
            }
        };
        Ok(turn_facts_from(work, outcome, held, WatchdogCut::Released))
    }

    async fn facts_db() -> LocalDb {
        let dir = tempfile::tempdir().unwrap().keep();
        let db = LocalDb::open_migrated_for_test(dir.join("facts.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','r','p','running',1,1,'{}');",
        )
        .await
        .unwrap();
        db
    }

    async fn insert_job(conn: &cairn_db::storage::TrackedConnection, job: &str) -> DbResult<()> {
        conn.execute(
            "INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at)
             VALUES(?1,'p','e','running',1,1)",
            (job,),
        )
        .await?;
        Ok(())
    }

    /// (suffix, state, start_reason, sequence, created_at, end_reason,
    /// ended_at, yield_reason, predecessor suffix).
    type Turn = (
        &'static str,
        &'static str,
        &'static str,
        i64,
        i64,
        Option<&'static str>,
        Option<i64>,
        Option<&'static str>,
        Option<&'static str>,
    );

    enum Expect {
        /// The pointer was never set: identical to the pre-pointer form.
        Legacy,
        /// The work turn is this suffix's turn, or none.
        Head(Option<&'static str>),
        /// The read fails visibly, naming this.
        Error(&'static str),
    }

    #[tokio::test]
    async fn turn_facts_read_the_work_turn_from_the_jobs_own_pointer() {
        let db = facts_db().await;
        let cases: Vec<(&str, Option<&str>, Vec<Turn>, Expect)> = vec![
            ("no-turns", None, vec![], Expect::Legacy),
            (
                "single-complete",
                None,
                vec![(
                    "a",
                    "complete",
                    "initial",
                    1,
                    10,
                    Some("completed"),
                    Some(20),
                    None,
                    None,
                )],
                Expect::Legacy,
            ),
            (
                "refused-launch-after-work",
                None,
                vec![
                    (
                        "a",
                        "failed",
                        "initial",
                        1,
                        10,
                        Some("error"),
                        None,
                        None,
                        None,
                    ),
                    (
                        "b",
                        "cancelled",
                        "resume",
                        2,
                        40,
                        Some("launch_refused"),
                        Some(41),
                        None,
                        Some("a"),
                    ),
                ],
                Expect::Legacy,
            ),
            (
                "created-at-tie-broken-by-sequence",
                None,
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        1,
                        10,
                        Some("completed"),
                        Some(12),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "interrupted",
                        "resume",
                        2,
                        10,
                        Some("user_stop"),
                        None,
                        None,
                        Some("a"),
                    ),
                ],
                Expect::Legacy,
            ),
            (
                "outcome-older-than-latest",
                None,
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        1,
                        10,
                        Some("completed"),
                        Some(15),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "cancelled",
                        "resume",
                        2,
                        20,
                        Some("user_stop"),
                        Some(25),
                        None,
                        Some("a"),
                    ),
                    ("c", "pending", "resume", 3, 30, None, None, None, Some("b")),
                ],
                Expect::Legacy,
            ),
            (
                "provider-hold",
                Some("b"),
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        1,
                        10,
                        Some("completed"),
                        Some(15),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "yielded",
                        "resume",
                        2,
                        20,
                        None,
                        None,
                        Some("provider_limit"),
                        Some("a"),
                    ),
                    ("c", "running", "resume", 3, 30, None, None, None, Some("b")),
                ],
                Expect::Head(Some("b")),
            ),
            (
                "yield-not-provider",
                Some("a"),
                vec![(
                    "a",
                    "yielded",
                    "initial",
                    1,
                    10,
                    None,
                    None,
                    Some("ask_user"),
                    None,
                )],
                Expect::Head(Some("a")),
            ),
            // Whole-second ties across a rotation, the old session's turn
            // carrying the higher sequence: the pointer still decides.
            (
                "tie-with-higher-old-sequence",
                Some("b"),
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        101,
                        10,
                        None,
                        Some(10),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "interrupted",
                        "correction_recovery",
                        1,
                        10,
                        Some("host_restart"),
                        Some(11),
                        None,
                        Some("a"),
                    ),
                ],
                Expect::Head(Some("b")),
            ),
            // A head refused before any process received it is passed over
            // through its explicit predecessor, not by timestamp.
            (
                "refused-head-steps-back",
                Some("c"),
                vec![
                    (
                        "a",
                        "complete",
                        "initial",
                        9,
                        10,
                        None,
                        Some(10),
                        None,
                        None,
                    ),
                    (
                        "b",
                        "interrupted",
                        "follow_up",
                        1,
                        10,
                        Some("host_restart"),
                        Some(11),
                        None,
                        Some("a"),
                    ),
                    (
                        "c",
                        "cancelled",
                        "follow_up",
                        2,
                        10,
                        Some("launch_refused"),
                        Some(12),
                        None,
                        Some("b"),
                    ),
                ],
                Expect::Head(Some("b")),
            ),
            (
                "only-refused",
                Some("a"),
                vec![(
                    "a",
                    "cancelled",
                    "initial",
                    1,
                    10,
                    Some("launch_refused"),
                    Some(10),
                    None,
                    None,
                )],
                Expect::Head(None),
            ),
            (
                "predecessor-cycle",
                Some("a"),
                vec![
                    (
                        "a",
                        "cancelled",
                        "follow_up",
                        1,
                        10,
                        Some("launch_refused"),
                        Some(10),
                        None,
                        Some("b"),
                    ),
                    (
                        "b",
                        "cancelled",
                        "follow_up",
                        2,
                        10,
                        Some("launch_refused"),
                        Some(10),
                        None,
                        Some("a"),
                    ),
                ],
                Expect::Error("cycle"),
            ),
        ];
        for (job, current, turns, expect) in cases {
            db.write(move |conn| {
                let turns = turns.clone();
                let expect = match &expect {
                    Expect::Legacy => Expect::Legacy,
                    Expect::Head(head) => Expect::Head(*head),
                    Expect::Error(text) => Expect::Error(text),
                };
                Box::pin(async move {
                    insert_job(conn, job).await?;
                    for (suffix, state, reason, sequence, created_at, end_reason, ended_at, yield_reason, _) in &turns {
                        conn.execute(
                            "INSERT INTO turns(id,job_id,state,start_reason,sequence,created_at,updated_at,
                               session_id,end_reason,ended_at,yield_reason)
                             VALUES(?1,?2,?3,?4,?5,?6,?6,?2,?7,?8,?9)",
                            params![
                                format!("{job}-{suffix}"),
                                job,
                                *state,
                                *reason,
                                *sequence,
                                *created_at,
                                *end_reason,
                                *ended_at,
                                *yield_reason
                            ],
                        )
                        .await?;
                    }
                    for (suffix, .., predecessor) in &turns {
                        if let Some(predecessor) = predecessor {
                            conn.execute(
                                "UPDATE turns SET predecessor_id = ?2 WHERE id = ?1",
                                (format!("{job}-{suffix}"), format!("{job}-{predecessor}")),
                            )
                            .await?;
                        }
                    }
                    if let Some(current) = current {
                        conn.execute(
                            "UPDATE jobs SET current_turn_id=?2 WHERE id=?1",
                            (job, format!("{job}-{current}")),
                        )
                        .await?;
                    }
                    let actual = turn_facts(conn, job).await;
                    match expect {
                        Expect::Error(text) => {
                            let error = actual.expect_err(job).to_string();
                            assert!(error.contains(text), "{job}: {error}");
                        }
                        expect => {
                            let head = match expect {
                                Expect::Head(head) => Some(head.map(|suffix| format!("{job}-{suffix}"))),
                                _ => None,
                            };
                            let expected = expected_facts(
                                conn,
                                job,
                                head.as_ref().map(|head| head.as_deref()),
                            )
                            .await?;
                            assert_eq!(
                                format!("{:?}", actual?),
                                format!("{expected:?}"),
                                "{job}"
                            );
                        }
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
    }

    /// A claimed recovery holds a watchdog-cut head live whatever turn its
    /// lease names: a Codex lease names the provider's turn, which no `turns`
    /// row carries. Released, the cut turn settles.
    #[tokio::test]
    async fn a_claim_on_the_cut_turns_run_holds_it_whatever_turn_the_lease_names() {
        let db = facts_db().await;
        db.write(|conn| {
            Box::pin(async move {
                insert_job(conn, "cut").await?;
                conn.execute_batch(
                    "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                       VALUES('cut-session','cut','codex','open',1,1,1);
                     INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
                       VALUES('cut-run','cut','cut-session','live',1,1);
                     INSERT INTO turns(id,job_id,session_id,run_id,state,start_reason,end_reason,
                         sequence,created_at,updated_at,ended_at)
                       VALUES('cut-a','cut','cut-session','cut-run','interrupted','initial',
                         'watchdog_recovery',1,10,20,20);
                     UPDATE jobs SET current_turn_id='cut-a' WHERE id='cut';
                     INSERT INTO codex_watchdog_leases(run_id,session_id,provider_turn_id,generation,
                         runner_boot_id,phase,phase_deadline_at,last_provider_progress_at,
                         last_worker_heartbeat_at,armed_at,updated_at,state)
                       VALUES('cut-run','cut-session','provider-turn','g','boot',
                         'post_tool_continuation',15,10,10,10,30,'recovery_claimed');",
                )
                .await?;
                let held = turn_facts(conn, "cut").await?;
                assert!(held.awaiting_watchdog_recovery, "{held:?}");
                assert!(held.live(), "{held:?}");

                conn.execute(
                    "UPDATE codex_watchdog_leases SET state='terminalized' WHERE run_id='cut-run'",
                    (),
                )
                .await?;
                let released = turn_facts(conn, "cut").await?;
                assert!(!released.awaiting_watchdog_recovery, "{released:?}");
                assert!(released.latest_turn_settled(), "{released:?}");
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// A pointer naming another job's turn and a chain of refused launches
    /// past the bound fail visibly; neither falls back to a guessed turn.
    #[tokio::test]
    async fn a_broken_pointer_or_an_overlong_refused_chain_fails_visibly() {
        let db = facts_db().await;
        db.write(|conn| {
            Box::pin(async move {
                insert_job(conn, "owner").await?;
                insert_job(conn, "foreign").await?;
                insert_job(conn, "overlong").await?;
                conn.execute(
                    "INSERT INTO turns(id,job_id,state,start_reason,sequence,created_at,updated_at,session_id)
                     VALUES('owner-a','owner','complete','initial',1,10,10,'owner')",
                    (),
                )
                .await?;
                conn.execute("UPDATE jobs SET current_turn_id='owner-a' WHERE id='foreign'", ())
                    .await?;
                let error = turn_facts(conn, "foreign").await.expect_err("foreign").to_string();
                assert!(error.contains("another job"), "{error}");

                // Exactly the bound of refused launches is walked to its end
                // (no turn a process received); one more is past it.
                let mut predecessor: Option<String> = None;
                for link in 0..=WORK_HEAD_WALK_LIMIT {
                    if link == WORK_HEAD_WALK_LIMIT {
                        conn.execute(
                            "UPDATE jobs SET current_turn_id=?1 WHERE id='overlong'",
                            (predecessor.clone().unwrap(),),
                        )
                        .await?;
                        let facts = turn_facts(conn, "overlong").await?;
                        assert!(facts.work_state.is_none(), "{facts:?}");
                    }
                    let id = format!("overlong-{link}");
                    conn.execute(
                        "INSERT INTO turns(id,job_id,state,start_reason,end_reason,sequence,created_at,updated_at,
                           session_id,predecessor_id)
                         VALUES(?1,'overlong','cancelled','follow_up','launch_refused',?2,10,10,'overlong',?3)",
                        params![id.as_str(), link as i64, predecessor.as_deref()],
                    )
                    .await?;
                    predecessor = Some(id);
                }
                conn.execute(
                    "UPDATE jobs SET current_turn_id=?1 WHERE id='overlong'",
                    (predecessor.clone().unwrap(),),
                )
                .await?;
                let error = turn_facts(conn, "overlong").await.expect_err("overlong").to_string();
                assert!(error.contains("exceeds"), "{error}");
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}
