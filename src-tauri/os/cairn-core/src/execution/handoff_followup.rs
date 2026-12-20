//! The steers a recipe agent node gets when a work turn ends without its
//! declared terminal artifact (cairn/8038, cairn/9130).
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
//! such turn end queues a system steer that states the fact, names the call,
//! and says how to end a turn early without being reported: ask through
//! `cairn:~/questions`, wait through `waitFor` or `cairn:~/wakes`. What a later
//! work turn that saw the steer and still ended without the artifact means
//! depends on how it ended:
//!
//! - It moved the node's branch head: the node is working in steps, and is
//!   steered again (the continue steer).
//! - It was cut off mid-work (the watchdog, a runner outage, a provider
//!   interrupt): the cut is not the node's choice, and it is steered again in
//!   the words every cut surface uses (`messages::cut_turn`). A first miss that
//!   was a cut gets those words instead of the reminder.
//! - Neither: the node stopped with nothing in flight. It is marked idle
//!   without handoff (`quiet`) and its parent is told.
//!
//! Re-steers are bounded: after [`RESTEER_CAP`] of them the next such turn end
//! marks the node too, as `progress_cap` or `cut`. Nothing resumes a marked
//! node automatically. The difference from the task path is the final miss: a
//! task fails so its waiting parent resumes, but failing a recipe node would
//! cascade through its execution, so the node stays Blocked and resumable and
//! the fact is surfaced instead.
//!
//! Progress is read as the branch head now against the head recorded with the
//! latest steer. The head is read before the settlement's write, never inside
//! it, and only for a node with its own branch; a head that cannot be read
//! counts as no progress, so a failure falls toward telling the parent.
//!
//! Every fact lives on the job row (`handoff_followup_turn_id`,
//! `handoff_followup_head`, `handoff_followup_nudges`, `handoff_unwritten_at`,
//! `handoff_unwritten_reason`) and each steer is written in the same
//! transaction as the row update that claims it, conditional on the turn the
//! previous steer recorded, so a restart or a replayed turn end can neither
//! repeat a steer nor surface a node that was never asked.
//!
//! ## Who owes one
//!
//! A top-level recipe node (`recipe_node_id` set, no `parent_job_id`) on an
//! unresolved issue whose status derives Blocked on a missing output, through
//! the same rule the sweep and the node summary read. Delegated tasks have
//! their own `return` follow-up, calls and workflows are one-shot and reaped,
//! and a thread has no output contract, so none of them reach this.
//!
//! A submission-gated node (`jobs.submission_gate`) owes its handoff by head,
//! not by artifact: a turn end owes one exactly when its logical head is not
//! its current submission's head and no publication of its PR is in flight,
//! whatever its status derives. The episode is the same, with the head the
//! node owes as its progress signal. A new submission ends the episode
//! (`merge_requests::submission`), and each episode's steers are keyed by the
//! submission generation it began under, so the next unsubmitted head is asked
//! afresh.
//!
//! ## Self-suspended work is left alone
//!
//! A turn that yielded (a `waitFor`, a held batch, a provider hold), failed, or
//! was stopped by the operator did not end its work and owes nothing. Neither
//! does a node that something durable will wake: an unanswered question or
//! permission request, a pending wait, an undelivered queued message, a
//! detached run batch still parked or running (its settlement queues the owed
//! notice that resumes the node, or answers its parked call inline; the status
//! derivation already keeps the job running for every such batch except one
//! whose call captured it inline, so that is the shape this arm meets), a result Cairn owes it that no turn has
//! carried yet (a detached batch's, or a suspended call's whose turn had
//! ended), or a sub-task that has started and is still open. A sub-task that never started does not count: the standard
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
//! A node with a child issue still being worked owes nothing either: an
//! unresolved child whose canonical execution is running, paused or held behind
//! an `after` gate (or whose authored next attempt is still held at `pending`),
//! and whose attention routes to this node
//! ([`live_child_routed_here`], through the same gate-owner walk the child's
//! notices take). A coordinator ends many clean turns while its children build,
//! and the child's review or settlement is what resumes it. A child resting
//! Idle for its coordinator's review still counts: its review notice has
//! already reached the coordinator, and what the coordinator owes next is that
//! review, not a submission. A child with no execution, or a resolved one, does
//! not count, so the merge of the last live child leaves the coordinator owing
//! its handoff at its next turn end.
//!
//! A profile generation's agent that ended its turn while its draft's trial
//! (its verification) runs owes nothing either: the trial's settlement wakes
//! it with what to do next. That fact lives in the private database, so it is
//! asked before the owning database's predicate ([`trial_running`]).
//!
//! ## Two halves of "wakes by itself"
//!
//! The predicate is the union of two different facts. What the job *awaits*
//! (a wait, a question, a permission, a started sub-task, a detached batch, a
//! check request of its own, an armed wake, a live child issue) is work outside its turn whose own settlement wakes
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
//!
//! ## Open work after the handoff
//!
//! A node outside the submission contract that wrote its artifact and then
//! took on work it left open owes that work ([`Owed::OpenWork`]): its todos
//! still open whose last update is later than its newest artifact version. A
//! stale list left from before the handoff never counts. Writing a new version
//! of the artifact ends the episode ([`artifact_written_conn`]), so each
//! version is judged afresh.
//!
//! ## After the turn end: the dead-air clock (tenet 1548)
//!
//! A turn end that owed nothing yet, because something durable was going to
//! wake the node, is settled again once that thing has settled without a
//! turn: the dead-air sweep (`orchestrator::lifecycle::dead_air`) re-runs this
//! same settlement ([`settle_from_sweep`]) for a node idle past
//! `execution::dead_air::DEAD_AIR_SETTLE_SECS`. The conditional updates make
//! the two callers safe against each other. Everything after the mark (the
//! escalation ladder, the operator fallback, the pauses that hold it) belongs
//! to `execution::dead_air`.

use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, RowExt};
use cairn_db::storage::QueryConn as _;
use cairn_db::turso::params;

/// What a turn end did about a recipe node's missing terminal artifact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingHandoff {
    /// Nothing is owed, or nothing is owed yet: the node is not blocked on its
    /// output after a turn that ended its work, it is waiting on something of
    /// its own, or it was already surfaced.
    NotOwed,
    /// The first steer was queued against the turn that just ended.
    Asked,
    /// A work turn that saw a steer ended without the artifact, but it moved
    /// the branch or was cut off, and the cap is not reached: it was steered
    /// again.
    Continued,
    /// The steer is out, and no work turn that saw it has ended yet. A replay
    /// of the turn end that sent it lands here too.
    AwaitingReply,
    /// A work turn that saw a steer also ended without the artifact, and it is
    /// not steered again. The node is now marked idle without handoff and its
    /// parent is owed the fact.
    Unhanded(UnhandedNode),
}

/// How many times a node is steered again after its first steer (the first
/// steer is not counted), continue and cut steers sharing one budget, before
/// the next miss tells its parent.
pub(crate) const RESTEER_CAP: i64 = 3;

/// Why a node was marked idle without handoff (`jobs.handoff_unwritten_reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnwrittenReason {
    /// A turn that saw a steer ended with no new commits and nothing it waits
    /// on.
    Quiet,
    /// Its turns kept being cut off mid-work past the cap.
    Cut,
    /// It kept committing past the cap without handing off.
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

    /// The stored value; a row marked before reasons were stored reads as
    /// `quiet`, the only way a node was marked then.
    pub fn from_stored(value: Option<&str>) -> Self {
        match value {
            Some("cut") => Self::Cut,
            Some("progress_cap") => Self::ProgressCap,
            _ => Self::Quiet,
        }
    }
}

/// A node just marked idle without handoff, as its parent hears of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnhandedNode {
    pub(crate) issue_id: String,
    pub(crate) issue_uri: String,
    pub(crate) node_uri: String,
    /// The work turn that ended without the artifact after the last steer. One
    /// episode is one turn, so this is the push's fingerprint.
    pub(crate) turn_id: String,
    pub(crate) reason: UnwrittenReason,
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
    settle_with(orch, job_id, run_id, HeadSource::Branch)
}

/// [`settle_missing_handoff`] with the branch head given rather than read, so
/// a test can say whether the turn moved it.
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
    /// Read the node's own branch through the version-control store.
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
        // The head is read before the write and never inside it, and only for
        // a node that may owe its handoff: every other turn end skips the
        // version-control read. A gated node's head is its logical head, the
        // one its submissions are judged against.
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

/// Settle node `job_id` again from the dead-air sweep, against the run its
/// latest work turn ran on: the same settlement a turn end makes, re-run once
/// the thing that excused that turn end has settled. `None` when the node has
/// no work turn with a run.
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

/// Whether a run request (`cairn://requests`) filed from one of job `job_id`'s
/// runs is still open: its settlement wakes the filer. Requests are
/// install-local, kept in the private database `private`, while the job's
/// runs live in its owning database `owning`, so the two are asked apart.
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

/// Whether job `job_id` is a node the settlement may steer and that has a
/// branch of its own to read progress from. A branchless job resolves to the
/// project's default branch, which moves with every merge, so it never reads
/// as having made progress. An idle node may owe work it opened after its
/// handoff, so one with open todos is read too.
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

/// The commit run `run_id`'s job branch points at now, or `None` when it
/// cannot be read.
async fn branch_head(orch: &Orchestrator, run_id: &str) -> Option<String> {
    match crate::runs::branch::resolve_current_for_run(orch, run_id).await {
        Ok(resolution) => Some(resolution.commit_id),
        Err(error) => {
            log::debug!("handoff follow-up: branch head of run {run_id} unreadable: {error}");
            None
        }
    }
}

/// Whether job `job_id`'s agent runs an open profile generation whose draft's
/// verification is still running: its settlement wakes the agent.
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

/// The key of the episode's `nudge`th steer (1-based). The first keeps the
/// unnumbered key steers had before they were numbered, so a node steered
/// then still reads its steer as seen.
fn steer_idempotency_key(job_id: &str, nudge: i64) -> String {
    if nudge <= 1 {
        format!("handoff-followup:{job_id}")
    } else {
        format!("handoff-followup:{job_id}:{nudge}")
    }
}

/// What a node owes at a turn end.
pub(crate) enum Owed {
    /// Its declared terminal artifact, by output name when it has one.
    Artifact(Option<String>),
    /// A submission of its logical head `head`; `submitted` is the current
    /// submission's head and generation, if any.
    Submission {
        head: String,
        submitted: Option<(String, i64)>,
    },
    /// Work it took on after writing its artifact `name` (at `written_at`)
    /// and left open: `open` todos updated since that version.
    OpenWork {
        name: String,
        written_at: i64,
        open: i64,
    },
}

impl Owed {
    /// What the dead-air telemetry calls this debt.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Artifact(_) => "artifact",
            Self::Submission { .. } => "submission",
            Self::OpenWork { .. } => "open_work",
        }
    }

    /// The gerund phrase for what the turn ended without, the past participle
    /// for what the node has not done, the verb for doing it, and the exact
    /// call that does it.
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

    /// The key of the episode's `nudge`th steer. A gated node's episode is
    /// scoped to the submission generation it began under, because a new
    /// submission ends the episode and the next one starts its steers over.
    fn key(&self, job_id: &str, nudge: i64) -> String {
        match self {
            Self::Artifact(_) => steer_idempotency_key(job_id, nudge),
            Self::Submission { submitted, .. } => format!(
                "{}:g{}",
                steer_idempotency_key(job_id, nudge),
                submitted.as_ref().map_or(0, |(_, generation)| *generation)
            ),
            // Each artifact version starts its own episode.
            Self::OpenWork { written_at, .. } => {
                format!("{}:w{written_at}", steer_idempotency_key(job_id, nudge))
            }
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

/// The first steer. It states the fact first, because the node's own last
/// message may have claimed the opposite, then the exact call, then how to end
/// a turn early without being reported, then what happens if it is ignored.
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

/// The steer for a turn that committed since the last steer but still did not
/// hand off: re-steer `n` of [`RESTEER_CAP`].
pub(crate) fn continue_text(owed: &Owed, n: i64) -> String {
    let (_, not_done, _, _) = owed.phrases();
    format!(
        "You have committed since the last reminder but have not {not_done}. Keep going \
         until the handoff, and end a turn early only to ask (`cairn:~/questions`) or to wait \
         (`waitFor`, `cairn:~/wakes`). This is follow-up {n} of {RESTEER_CAP} after the first \
         reminder; a turn that commits or is cut off uses one, and once they are used up the \
         next turn that ends without it tells your parent."
    )
}

/// The steer for a turn cut off mid-work before the handoff: the cut is named
/// in the words every cut surface uses.
pub(crate) fn cut_text(owed: &Owed, cuts: &cairn_db::job_head::CutTurns) -> String {
    let (_, not_done, act, call) = owed.phrases();
    format!(
        "{}, before you had {not_done}, so nothing has been handed off. Continue where you \
         left off, and {act} it when the work is done: {call}.",
        crate::messages::cut_turn::your_last_turn_was_cut(cuts)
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
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    will_wake_by_itself_at(conn, job_id, chrono::Utc::now().timestamp()).await
}

/// [`will_wake_by_itself`] judged at `now`.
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

/// The awaited facts the arms cannot spell in SQL: an armed wake whose trigger
/// can still fire, and a live child issue whose attention routes to the job.
async fn awaited_beyond_its_rows(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    Ok(armed_wake_outstanding(conn, job_id).await? || live_child_routed_here(conn, job_id).await?)
}

/// The unresolved child issues of job `?1`'s issue with a live attempt: a
/// canonical execution running, paused or held behind an `after` gate, or an
/// authored next attempt still held at `pending`, which is how a hold filed as
/// a new attempt stands until release. Whether each child's attention routes
/// to the job is judged per row afterwards.
const LIVE_CHILD_CANDIDATES_SQL: &str = concat!(
    "SELECT child.id FROM jobs me
       JOIN issues child ON child.parent_issue_id = me.issue_id
      WHERE me.id = ?1
        AND NOT EXISTS (SELECT 1 FROM issues resolved_issue
                         WHERE resolved_issue.id = child.id AND ",
    cairn_db::resolved_issue_sql!(),
    ")
        AND EXISTS (SELECT 1 FROM executions e
                     WHERE e.issue_id = child.id
                       AND ((e.lifecycle = 'canonical'
                             AND e.status IN ('running', 'paused', 'held'))
                            OR (e.lifecycle = 'pending' AND e.status = 'held')))
      ORDER BY child.id"
);

/// Whether job `job_id` has a child issue still being worked whose notices
/// (its questions, its review, its settlement) reach the job: the routing the
/// child's own facts use, so this never exempts a node the child would not wake.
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

/// Whether job `job_id` awaits something whose settlement wakes it: the
/// awaited half of [`will_wake_by_itself`], with the armed wakes and live
/// children.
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

/// Whether Cairn owes job `job_id` a delivery it has not carried yet: the
/// undelivered half of [`will_wake_by_itself`].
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

/// Record each stranded episode once, as a runner event keyed by its
/// predecessor turn, and return the ones recorded now.
pub(crate) async fn record_stranded_yields(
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

pub(crate) fn quoted(states: &[&str]) -> String {
    states
        .iter()
        .map(|state| format!("'{state}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A node's current turn-end wave is still in flight: its lanes have not all
/// settled, so the settled-checks edge that fires a subscription on them is
/// still to come. The run queue's own reading of an active attempt.
pub(crate) static WAVE_IN_FLIGHT_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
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

/// Whether the fact that fires `subscription` is still to come.
async fn trigger_can_fire(
    conn: &cairn_core_base::storage::TrackedConnection,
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
        return crate::execution::terminal_refs::terminal_is_live_conn(conn, reference).await;
    }
    if let Some(clause) = RebuildClause::from_subscription(subscription) {
        return rebuild_can_fire(conn, job_id, &clause).await;
    }
    Ok(false)
}

/// Whether the checks at `uri` are still to settle: one check request that is
/// still open, or a node's `/checks` whose turn-end wave is in flight.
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

/// A rebuild subscription still exists only until it fires. One waiting on an
/// issue can never fire if that issue was closed without merging, or if it is
/// the subscriber's own issue, whose merge waits on the very handoff missing.
async fn rebuild_can_fire(
    conn: &cairn_core_base::storage::TrackedConnection,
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
    /// The branch head recorded with the latest steer.
    followup_head: Option<String>,
    /// Steers sent in this episode, as stored: 0 on a row steered before they
    /// were counted.
    nudges: i64,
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
                    j.uri_segment, j.handoff_followup_head, j.handoff_followup_nudges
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
    }))
}

/// What a turn that saw a steer and still ended without the artifact gets.
enum Next {
    Steer(String),
    Mark(UnwrittenReason),
}

/// Queue the episode's `nudge`th steer for the node's next turn.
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

/// Whether a publication of the job's PR is in flight: its PR step is still
/// running, or a held publication waits for the forge.
pub(crate) async fn publication_in_flight(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    Ok(conn
        .query_first_row(
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM merge_requests
                                     WHERE job_id = ?1 AND status = 'open'
                                       AND prose_hold_state IS NOT NULL)
                         OR EXISTS (SELECT 1 FROM action_runs
                                     WHERE parent_job_id = ?1
                                       AND status IN ('pending', 'running'))",
            params![job_id],
        )
        .await?
        .is_some())
}

/// What the node owes at this turn end, or `None` when it owes nothing. A
/// gated node owes a submission of `head` (its logical head, `None` when
/// unreadable, which owes nothing it can name); any other node owes its
/// declared terminal artifact.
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
            || publication_in_flight(conn, job_id).await?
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
    // Read the derivation's verdict rather than re-deriving the contract, so
    // this seam can never disagree with the job's status.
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

/// The work an idle node took on after its newest artifact version and left
/// open: its open todos last updated after that version was written. A list
/// left standing from before the handoff owes nothing.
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

/// What node `job_id` owes now, judged as a turn end would: `None` when it
/// owes nothing or is not a recipe node on an unresolved issue. `head` and
/// `gated` are as for [`settle_conn`].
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

/// Job `job_id` wrote a new version of an artifact of its own: for a recipe
/// node outside the submission contract this ends its handoff episode and its
/// dead-air silence, so the next miss is asked afresh. A gated node's episode
/// ends at its next submission instead (`merge_requests::submission`).
pub(crate) async fn artifact_written_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<()> {
    let reset = conn
        .execute(
            "UPDATE jobs SET handoff_followup_turn_id = NULL, handoff_followup_head = NULL,
                             handoff_followup_nudges = 0, handoff_unwritten_at = NULL,
                             handoff_unwritten_reason = NULL, dead_air_anchor_at = NULL,
                             dead_air_escalations = 0, dead_air_operator_anchor = NULL
              WHERE id = ?1 AND submission_gate = 0 AND parent_job_id IS NULL
                AND recipe_node_id IS NOT NULL
                AND (handoff_followup_turn_id IS NOT NULL OR handoff_unwritten_at IS NOT NULL
                     OR dead_air_anchor_at IS NOT NULL)",
            params![job_id],
        )
        .await?;
    if reset > 0 {
        let _ =
            cairn_db::stored_status::notifications::child_dead_air_ended(conn, job_id, at).await?;
    }
    Ok(())
}

/// `head` is the node's head as read before the write: its branch head, or a
/// gated node's logical head. `gated` says the node is under the submission
/// contract.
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

    // A turn cut off mid-work did not choose to stop: the same filter the
    // task's `return` follow-up uses, so only a cut of this very turn counts.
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
            queue_steer(conn, job_id, run_id, &text, &owed.key(job_id, 1)).await?;
            return Ok(MissingHandoff::Asked);
        }
        Some(asked_at) if asked_at == latest.id => return Ok(MissingHandoff::AwaitingReply),
        Some(asked_at) => asked_at,
    };
    let nudges = node.nudges.max(1);
    if !crate::execution::delegation::system_direct_seen_by(
        conn,
        job_id,
        &owed.key(job_id, nudges),
        &latest,
    )
    .await?
    {
        return Ok(MissingHandoff::AwaitingReply);
    }
    // Progress needs both heads: an unreadable one, now or at the steer,
    // counts as none, so the failure falls toward telling the parent.
    let progressed = matches!(
        (head, node.followup_head.as_deref()),
        (Some(now), Some(then)) if now != then
    );
    let resteers = nudges - 1;
    let next = match (&cut, progressed) {
        (Some(cuts), _) if resteers < RESTEER_CAP => Next::Steer(cut_text(&owed, cuts)),
        (None, true) if resteers < RESTEER_CAP => Next::Steer(continue_text(&owed, resteers + 1)),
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
            queue_steer(conn, job_id, run_id, &text, &owed.key(job_id, nudges + 1)).await?;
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
