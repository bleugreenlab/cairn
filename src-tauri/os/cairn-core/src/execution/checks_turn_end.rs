//! Turn-end (`when:idle` / `when:review`) project-check cadence.
//!
//! Where the `when:write` runner ([`crate::execution::checks`]) fires mid-turn
//! against a just-sealed commit and streams into the live transcript, this cadence
//! fires at TURN-END — when the agent goes idle — where there is no running turn
//! and no `RunContext` to stream into. It is invoked from the two turn-end hooks in
//! `orchestrator::lifecycle` (`finalize_run` and `transition_to_warm_state`),
//! detached onto a background task so the minutes-long suite never blocks the turn
//! from ending.
//!
//! ## Cadence gate
//!
//! `when:review` checks (including the `idle` legacy alias) run at every
//! turn-end; `when:write` never runs here (it is the mid-turn cadence). "Every
//! turn-end" includes a turn that yields on its own pending work, and a late
//! turn-end acknowledgement after the agent resumes. These arm a wave but yield
//! to the head turn in the bounded settle loop, so self-suspension cannot leave
//! an owed review without a polling wave.
//!
//! One exception rides beside the wave rather than in it: a head that changes a
//! pin the target's `pinBumps` declares also gets that spec's checks, whatever
//! their cadence, once per platform the spec names, so the `pinBump` merge gate
//! finds every verdict it requires (`launch_pin_bump_lanes`).
//! Selection reuses the write cadence's machinery
//! ([`crate::execution::selection::plan_checks`], the impact gate, placeholder
//! substitution) via [`crate::execution::checks::applicable_turn_end_checks`], and
//! results share the `check_result_cache` keyed by each check's input hash.
//!
//! ## Unsandboxed by design
//!
//! At turn-end the agent is idle, so an interactive fence permission prompt would
//! hang with no one to answer. The suite therefore runs UNCONFINED, with host
//! permissions: these are trusted, system-driven project-config commands read
//! from the live main checkout — the identical trust basis as the write cadence.
//! The decision itself lives with the batch submission, in
//! [`cairn_fleet::check_declaration::CHECK_CADENCE_SANDBOX_MODE`], which both cadences share.
//!
//! This is load-bearing rather than incidental. macOS sandboxes do not nest, so a
//! confined suite exits `71` the moment a test spawns its own `sandbox-exec`, and
//! the `CAIRN_SANDBOXED=1` that accompanies any policy makes fence-sensitive tests
//! self-skip — which is how this lane came to be structurally red on every branch
//! (CAIRN-3124). Confinement is not what keeps a review check from publishing:
//! [`crate::fleet::MutationPolicy::PureVerdict`] is.
//!
//! ## No fold
//!
//! The turn is over and there is no commit to amend, so check-made changes are NOT
//! folded (unlike the write cadence). Turn-end checks are pure verifies (tests),
//! not fixers; a verify that dirties tracked files would leave the worktree != HEAD
//! and is out of contract for this cadence.
//!
//! ## Slot-backed concurrency
//!
//! Each cache-miss review check is its own request, placed and priced by
//! itself, and the requests run concurrently. A request carries no cell
//! affinity: the executor sends it to the cell where its command class most
//! recently completed. Each suite's
//! verdict is recorded as its request settles; delivery and the failure wake
//! wait for the whole set. The slot scheduler owns admission and backpressure; the shared check engine still
//! owns caching, parsing, ordered results, cancellation, and wake delivery. There
//! is no clone or in-place fallback. Substrate failures become infrastructure
//! verdicts and the command is never invoked elsewhere.
//!
//! ## Wall time against the budget
//!
//! The wave records on its attempt row when its lanes reached the fleet, when
//! the last returned, how long it first deferred to the node, and the
//! observations its lanes recorded. The `/checks` header renders them against
//! `checkBudgets.reviewWaveSeconds` ([`wave_budget_line`]). The line measures
//! and never gates: it changes no verdict and no wake.
//!
//! ## Two guards keep it from looping
//!
//! - Single-flight (`Orchestrator::try_begin_turn_end_checks`): a rapid re-idle
//!   never stacks a second suite for the same job.
//! - Delivery-state dampening: red checks may intentionally execute again, but an
//!   unchanged sealed tree plus unchanged *actionable* verdicts wakes the author
//!   only once. Identity is each lane's pass/fail verdict about the change; a lane
//!   with no verdict (infrastructure, capacity, timeout, runner or spawn error,
//!   suppression, or dropped before running) contributes nothing to it, so that
//!   state lives only in the passive record and the renderer. A genuine lane
//!   appearing, disappearing, or flipping wakes normally.
//!
//! ## The node's own work has right of way
//!
//! A wave plans at turn-end but takes admission minutes later, and by then the
//! node it checks is often working again — running its own suite, or a
//! `cairn check run` it invoked. Launching there put the review lanes into
//! contention with the very commands the agent is iterating on, and the node's
//! next commit then cancelled the wave mid-suite, having already spent a
//! placement and part of a heavy compile.
//!
//! So the wave yields: it waits for the node to go quiet before it asks any
//! machine for room ([`defer_until_node_settles`]). A commit landing during that
//! wait withdraws the wave for free, before admission; a wave that reaches the
//! machine reaches it against a tree the node has stopped moving. The wait is
//! bounded and always ends in a wave that runs — see [`WAVE_SETTLE_CEILING_MS`]
//! for why deferral may never become suppression.

use crate::config::project_source::{resolve, Revision};
use crate::config::tree_readers::JjStoreTree;
use std::collections::BTreeSet;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use cairn_uri::{build_node_checks_uri, build_task_checks_uri};
use sha2::{Digest, Sha256};

use crate::execution::checks::{
    check_input_hashes, execute_check_contract, load_checks_contract_at_commit_detailed,
    resolve_check_contract_at_commit, resolve_check_timeout_ms, turn_end_plans, CheckConsumer,
    CheckExecMode, CheckFailureKind, CheckOutcome, CheckProducer, CheckRunProducer, CheckRunTarget,
    CheckStatusBoard, PlannedCheckBatchItem, PlannedCheckRequest, DEFAULT_REVIEW_CHECK_TIMEOUT_MS,
};
use crate::execution::inputs::{
    any_check_declares_inputs, ResolvedInputs, TreeBlobs, TreeSnapshot,
};
use crate::execution::selection::{plan_checks, CheckPlan};
use crate::execution::wire::CheckResourceIdentityInput;
use crate::fleet::CellPriority;
use crate::orchestrator::{
    attention_push, Orchestrator, TurnEndCancel, TurnEndCancelReason, TurnEndSlot, TurnEndSuccessor,
};
use cairn_core_base::jj::{
    logical_changed_files, logical_tree_hash, tree_entries, GraphFileChange,
};
use cairn_core_base::storage::{LocalDb, RowExt};

/// Internal batch input carrying newline-delimited changed paths to the executor,
/// which materializes them and sets `CAIRN_CHECK_CHANGED_FILES` to the local path.
/// Chars of the live log file surfaced in the "running" render.
const LOG_TAIL_CHARS: usize = 2_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnEndAttempt {
    pub id: String,
    pub state: String,
    pub reason: Option<String>,
    /// Unix milliseconds.
    pub created_at: i64,
    /// Unix milliseconds of the last state change.
    pub updated_at: i64,
}

/// The immutable facts a review wave planned with: the head it pinned, the fork
/// point it measured that head's change from, the head's tree, the checks
/// contract the head declares (with the checks this build cannot run), which of
/// those checks apply, and every check's input hash at the tree.
///
/// They are everything the `/checks` projection reads about a head, so a wave
/// publishes them twice. In memory while it runs, so the live projection does no
/// VCS work of its own; and on its attempt row for good, because once a merge or
/// close retires the node's branch none of this can be recomputed, and the
/// retired projection answers from the last plan recorded here.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WavePlan {
    pub head: String,
    /// Absent on legacy plans whose configuration provenance was not recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub governing_revision: Option<cairn_config::project_source::ConfigRevision>,
    pub base: String,
    pub tree_hash: String,
    pub checks: std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
    /// Every check that applies to the head's change, whatever its cadence.
    /// A plan recorded before this held write lanes lists only the review
    /// lanes it ran, so a reader must not take a lane's absence from an old
    /// record as its exclusion.
    pub applicable_names: std::collections::HashSet<String>,
    pub input_hashes: std::collections::HashMap<String, String>,
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub whole_suite_hashes: std::collections::HashMap<String, String>,
    /// The toolchain identity the wave planned under, which its lanes'
    /// borrowed verdicts must have been produced under
    /// ([`crate::execution::cache::HeadVerdictKeys::expected_toolchain`]).
    /// Recorded so a retired node's lanes read by the same key without the
    /// checkout. A plan recorded before this field existed reads as expecting
    /// no measured runtime, which no borrowed verdict matches; its own rows
    /// still answer.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub expected_toolchain: String,
    /// The checks the head declares that this build cannot run. Never planned,
    /// but listed beside the lanes, so they do not vanish from `/checks` while
    /// a wave runs or after the branch retires. A plan recorded before this
    /// field existed reads as declaring none.
    #[serde(
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty",
        with = "recorded_unsupported"
    )]
    pub unsupported:
        std::collections::BTreeMap<String, crate::config::project_settings::UnsupportedCheck>,
    /// How the wave captured `head`: the head before and after preparation, its
    /// Git tree, the exact base, and any accepted-install warning. Absent from a
    /// plan recorded before captures existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture: Option<crate::execution::checks::CheckCapture>,
    /// `base` keyed for each subtracting check, from the document the wave
    /// shipped its lint lanes, so a reader of the plan judges a lint row that
    /// subtracted another base against this one without the checkout. Absent
    /// from a plan recorded before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_lint: Option<crate::execution::lint_baseline::ReaderBaseKeys>,
    /// The repo-relative paths `head` changes from `base`, which tell an
    /// unverified lint lane's findings in the branch's diff from the rest
    /// while the wave runs and after the node retires. Absent from a plan
    /// recorded before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_paths: Option<std::collections::BTreeSet<String>>,
}

/// [`WavePlan::unsupported`] as recorded in `plan_json`: each check together
/// with the entry it was declared as. `UnsupportedCheck` does not serialize
/// that entry, and the `/checks` lane reads the check's declared `when` and
/// `policy` from it.
mod recorded_unsupported {
    use crate::config::project_settings::UnsupportedCheck;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Recorded {
        field: String,
        value: String,
        #[serde(default)]
        known: Vec<String>,
        notice: String,
        #[serde(default)]
        declared: serde_yaml::Value,
    }

    pub(super) fn serialize<S: Serializer>(
        checks: &BTreeMap<String, UnsupportedCheck>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        checks
            .iter()
            .map(|(name, check)| {
                (
                    name,
                    Recorded {
                        field: check.field.clone(),
                        value: check.value.clone(),
                        known: check.known.clone(),
                        notice: check.notice.clone(),
                        declared: check.declared.clone(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>()
            .serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<String, UnsupportedCheck>, D::Error> {
        Ok(BTreeMap::<String, Recorded>::deserialize(deserializer)?
            .into_iter()
            .map(|(name, recorded)| {
                (
                    name,
                    UnsupportedCheck {
                        field: recorded.field,
                        value: recorded.value,
                        known: recorded.known,
                        notice: recorded.notice,
                        declared: recorded.declared,
                    },
                )
            })
            .collect())
    }
}

/// Keep the plan a wave published on its attempt row: the durable half of
/// [`WavePlan`]. Best-effort, like the deferral record. A wave that cannot
/// record its plan still runs; only the retired projection of this one head
/// goes without it.
async fn record_wave_plan(db: &LocalDb, job_id: &str, attempt_id: &str, plan: &WavePlan) {
    let recorded = match serde_json::to_string(plan) {
        Ok(json) => db
            .execute(
                "UPDATE turn_end_check_attempts SET sealed_commit = ?1, plan_json = ?2
                  WHERE id = ?3 AND job_id = ?4",
                (plan.head.as_str(), json.as_str(), attempt_id, job_id),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    };
    if let Err(error) = recorded {
        log::warn!(
            "turn-end checks for job {}: could not record the wave's plan ({error}); \
             this head's lanes will not be readable once its branch retires",
            short_id(job_id)
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TurnEndDisposition {
    Skipped(&'static str),
    Withdrawn(String),
    CacheCovered(&'static str),
    Cancelled(String),
    /// The node's branch cannot take its base cleanly. Nothing was installed
    /// or run; the producing owner is notified through the conflict episode.
    ConflictsWithBase(String),
    /// Preparation refused for another stated reason (busy, cooldown, timed
    /// out, unresolved). No verdict, no wake.
    Unprepared(String),
    CompletedWithDelivery,
    /// The wave delivered what its lanes recorded, but Cairn cancelled some of
    /// them before they produced a verdict ([`CancelledLane`]). Never
    /// `completed`: a wave holding a no-verdict lane did not answer for its
    /// head. One the runner's own stop cut short settles the way the startup
    /// reconciliation settles a wave the restart interrupted, so the next boot
    /// re-runs it ([`attempt_interrupted_by_restart`]).
    LanesCancelled {
        reason: String,
        by_runner_stop: bool,
    },
}
impl TurnEndDisposition {
    fn terminal(&self) -> (&'static str, String) {
        match self {
            Self::ConflictsWithBase(r) => ("conflicts_with_base", r.clone()),
            Self::Unprepared(r) => ("unprepared", r.clone()),
            Self::Skipped(r) => ("skipped", (*r).into()),
            Self::Withdrawn(r) => ("withdrawn", r.clone()),
            Self::CacheCovered(r) => ("cache_covered", (*r).into()),
            Self::Cancelled(r) => ("cancelled", r.clone()),
            Self::CompletedWithDelivery => (
                "completed",
                "check wave completed and delivery was persisted".into(),
            ),
            Self::LanesCancelled {
                reason,
                by_runner_stop: true,
            } => ("failed", reason.clone()),
            Self::LanesCancelled {
                reason,
                by_runner_stop: false,
            } => ("cancelled", reason.clone()),
        }
    }
}

pub fn request_turn_end_attempt(orch: &Orchestrator, job_id: &str) -> Result<String, String> {
    request_turn_end_attempt_inner(orch, job_id, false)?
        .ok_or_else(|| "unconditional turn-end request was not inserted".to_owned())
}

pub(crate) fn request_recovery_attempt(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    request_turn_end_attempt_inner(orch, job_id, true)
}

fn request_turn_end_attempt_inner(
    orch: &Orchestrator,
    job_id: &str,
    recovery: bool,
) -> Result<Option<String>, String> {
    let attempt_id = cairn_common::ids::mint_child(job_id);
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.write(move |conn| {
            let (id, job) = (attempt_id.clone(), job_id.clone());
            Box::pin(async move {
                if recovery {
                    // A successful turn already handed its work to the arming
                    // hook. Recovery must not mint a second attempt in between.
                    let mut rows = conn.query(
                        "SELECT 1 FROM jobs j
                           JOIN turn_end_check_attempts a ON a.id=j.current_turn_id AND a.job_id=j.id
                          WHERE j.id=?1 AND a.state IN ('requested','claimed','runtime_started','deferred','submitted')",
                        (job.as_str(),),
                    ).await?;
                    if rows.next().await?.is_some() {
                        return Ok(None);
                    }
                    let mut pending = conn.query(
                        "SELECT successor_attempt_id FROM check_compile_holds
                         WHERE job_id=?1 AND state='rearm_pending' LIMIT 1", (job.as_str(),)
                    ).await?;
                    if let Some(row) = pending.next().await? {
                        use cairn_core_base::storage::RowExt;
                        // Announce the reserved ID without consuming demand.
                        // Only the winner of the in-memory slot may claim it.
                        return Ok(Some(row.text(0)?));
                    }
                }
                insert_turn_end_request(conn, &job, &id).await?;
                Ok::<_, cairn_core_base::storage::DbError>(Some(id))
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

async fn insert_turn_end_request(
    conn: &cairn_db::storage::TrackedConnection,
    job: &str,
    id: &str,
) -> cairn_core_base::storage::DbResult<()> {
    conn.execute(
        "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,created_at,updated_at)
         VALUES (?1,?2,'requested',NULL,unixepoch()*1000,unixepoch()*1000)",
        (id, job),
    )
    .await?;
    point_idle_job_at_request(conn, job, id, "requested").await
}

async fn point_idle_job_at_request(
    conn: &cairn_db::storage::TrackedConnection,
    job: &str,
    id: &str,
    state: &str,
) -> cairn_core_base::storage::DbResult<()> {
    let repointed = conn.execute(
        "UPDATE jobs SET turn_end_check_attempt_id=?1 WHERE id=?2
           AND NOT EXISTS (SELECT 1 FROM turn_end_check_attempts current
                            WHERE current.id=jobs.turn_end_check_attempt_id
                              AND current.state IN ('requested','claimed','runtime_started','deferred','submitted'))",
        (id, job),
    ).await?;
    if repointed > 0 {
        let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state(conn, job, Some(state))
            .await?;
    }
    Ok(())
}

/// Record the obligation using the completed turn's id, so only the hook for
/// that exact turn can consume it. The caller owns the terminal transaction.
pub(crate) async fn request_checks_for_completed_turn(
    conn: &cairn_db::storage::TrackedConnection,
    turn: &str,
) -> cairn_core_base::storage::DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT j.id, j.recipe_node_id, j.execution_id
           FROM turns t JOIN jobs j ON j.id=t.job_id AND j.current_turn_id=t.id
          WHERE t.id=?1",
            (turn,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let job = row.text(0)?;
    let (Some(node), Some(execution)) = (row.opt_text(1)?, row.opt_text(2)?) else {
        return Ok(());
    };
    drop(rows);
    match crate::execution::jobs::node_ships_a_pr_conn(conn, &node, &execution).await {
        Ok(false) => Ok(()),
        // Same fail-open policy as the live arming gate.
        Ok(true) => insert_turn_end_request(conn, &job, turn).await,
        Err(error) => {
            log::warn!(
                "turn-end checks for job {job}: PR topology unresolved ({error}); recording intent"
            );
            insert_turn_end_request(conn, &job, turn).await
        }
    }
}

pub(crate) enum PreparedTurnEndAttempt {
    Missing,
    AlreadyTaken,
    Taken,
}

/// Reserve this request once, without displacing a wave already in flight.
/// The single-flight winner sets the canonical pointer when claiming the slot.
pub(crate) fn take_prepared_turn_end_attempt(
    orch: &Orchestrator,
    job: &str,
    turn: &str,
) -> Result<PreparedTurnEndAttempt, String> {
    let dbs = orch.db.clone();
    let (job, turn) = (job.to_string(), turn.to_string());
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job)
            .await
            .map_err(|e| e.to_string())?;
        db.write(move |conn| {
            let (job, turn) = (job.clone(), turn.clone());
            Box::pin(async move {
                let taken = conn.execute(
                    "UPDATE turn_end_check_attempts SET state='claimed',updated_at=unixepoch()*1000
                       WHERE id=?1 AND job_id=?2 AND state='requested'",
                    (turn.as_str(), job.as_str()),
                ).await?;
                if taken == 0 {
                    let mut rows = conn
                        .query(
                            "SELECT 1 FROM turn_end_check_attempts WHERE id=?1 AND job_id=?2",
                            (turn.as_str(), job.as_str()),
                        )
                        .await?;
                    return Ok(if rows.next().await?.is_some() {
                        PreparedTurnEndAttempt::AlreadyTaken
                    } else {
                        PreparedTurnEndAttempt::Missing
                    });
                }
                let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state_if_pointed(
                    conn, &job, &turn, "claimed",
                )
                .await?;
                Ok::<_, cairn_core_base::storage::DbError>(PreparedTurnEndAttempt::Taken)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

/// If an older wave settled while the turn-end hook was still arming, keep
/// the completed head's prepared request visible to activity and recovery.
async fn promote_prepared_turn_end_attempt(
    conn: &cairn_db::storage::TrackedConnection,
    job: &str,
) -> cairn_core_base::storage::DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT a.id, a.state FROM jobs j
           JOIN turn_end_check_attempts a ON a.id=j.current_turn_id AND a.job_id=j.id
          WHERE j.id=?1 AND a.state IN ('requested','claimed')",
            (job,),
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let (id, state) = (row.text(0)?, row.text(1)?);
        drop(rows);
        point_idle_job_at_request(conn, job, &id, &state).await?;
    }
    Ok(())
}

const BRANCH_ADVANCE_PREFIX: &str = "Branch advance: ";
const BRANCH_ADVANCE_SEPARATOR: &str = " — ";
const BRANCH_ADVANCE_KEPT: &str =
    "kept; verdicts remain at the wave's original head, not the advanced head";

/// The advances [`record_branch_advance`] recorded as keeping the wave, each as
/// the advance described itself, from an attempt's `branch_advance_reason`.
fn kept_branch_advances(reason: &str) -> Vec<String> {
    reason
        .lines()
        .filter_map(|line| line.strip_prefix(BRANCH_ADVANCE_PREFIX))
        .filter_map(|advance| advance.rsplit_once(BRANCH_ADVANCE_SEPARATOR))
        .filter(|(_, disposition)| *disposition == BRANCH_ADVANCE_KEPT)
        .map(|(described, _)| described.to_string())
        .collect()
}

const DECLINED_CARRY_PREFIX: &str = "Carry declined: onto ";
const DECLINED_CARRY_DISPOSITION: &str = "own patch replays unchanged, so nothing was \
     installed and the handed-off head is judged as it stands; a commit, a check request or \
     the merge carries it";

/// The live base the wave's capture declined to carry the handed-off head
/// onto, as `branch@commit`, from an attempt's `branch_advance_reason`.
fn declined_carry_onto(reason: &str) -> Option<String> {
    reason
        .lines()
        .filter_map(|line| line.strip_prefix(DECLINED_CARRY_PREFIX))
        .filter_map(|line| line.split_once(BRANCH_ADVANCE_SEPARATOR))
        .map(|(onto, _)| onto.to_string())
        .next_back()
}

/// The `branch_advance_reason` line [`declined_carry_onto`] reads back.
fn declined_carry_evidence(base_branch: &str, onto_base: &str, head: &str) -> String {
    format!(
        "\n{DECLINED_CARRY_PREFIX}{base_branch}@{}{BRANCH_ADVANCE_SEPARATOR}judging `{}`: \
         {DECLINED_CARRY_DISPOSITION}",
        &onto_base[..onto_base.len().min(12)],
        &head[..head.len().min(12)],
    )
}

/// Say on the wave's own attempt that its capture declined a carry: the
/// attempt's reason, the `/checks` header and the reviewer's settlement all
/// read it from there.
async fn record_declined_carry(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    base_branch: &str,
    onto_base: &str,
    head: &str,
) -> Result<(), String> {
    let evidence = declined_carry_evidence(base_branch, onto_base, head);
    let changed = db
        .execute(
            "UPDATE turn_end_check_attempts
            SET branch_advance_reason = branch_advance_reason || ?1,
                reason = COALESCE(reason,'') || ?1
          WHERE id = ?2 AND job_id = ?3",
            (evidence.as_str(), attempt_id, job_id),
        )
        .await
        .map_err(|error| error.to_string())?;
    if changed != 1 {
        return Err(format!(
            "turn-end attempt {attempt_id} for job {job_id} was not found"
        ));
    }
    Ok(())
}

/// The head a node's current review wave settled on, with the base carries it
/// was kept across.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SettledWaveHead {
    pub(crate) head: String,
    pub(crate) kept_across: Vec<String>,
    /// The live base, as `branch@commit`, the wave declined to carry its
    /// handed-off head onto because the head's own patch replays onto it
    /// unchanged. The head is then behind that base until something carries it.
    pub(crate) declined_onto: Option<String>,
}

fn wave_is_moving(state: &str) -> bool {
    matches!(
        state,
        "requested" | "claimed" | "runtime_started" | "deferred" | "submitted"
    )
}

/// Whether the current review wave has sealed this head and is still in flight.
pub(crate) async fn wave_active_at(db: &LocalDb, job_id: &str, head: &str) -> Result<bool, String> {
    let state = db
        .query_opt_text(
            "SELECT a.state
               FROM jobs j JOIN turn_end_check_attempts a ON a.id = j.turn_end_check_attempt_id
              WHERE j.id = ?1 AND a.sealed_commit = ?2",
            (job_id.to_string(), head.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(state.as_deref().is_some_and(wave_is_moving))
}

/// The head `job_id`'s current review wave checked, once that wave is over and
/// answered for it. `None` while it is still moving, when it ended before
/// planning a head (nothing applied, preparation refused), and when a restart
/// cut it short, since the next boot owes that head a fresh wave.
pub(crate) async fn settled_wave_head(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<SettledWaveHead>, String> {
    let row = db
        .query_opt(
            "SELECT a.state, a.reason, a.sealed_commit, COALESCE(a.branch_advance_reason, '')
               FROM jobs j JOIN turn_end_check_attempts a ON a.id = j.turn_end_check_attempt_id
              WHERE j.id = ?1",
            (job_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.text(3)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((state, reason, Some(head), advances)) = row else {
        return Ok(None);
    };
    if wave_is_moving(&state) || attempt_interrupted_by_restart(&state, reason.as_deref()) {
        return Ok(None);
    }
    Ok(Some(SettledWaveHead {
        head,
        kept_across: kept_branch_advances(&advances),
        declined_onto: declined_carry_onto(&advances),
    }))
}

/// The base conflict a review wave met instead of a head to check: the branch
/// head, the exact base it could not take, and the paths that conflicted.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct WaveConflict {
    pub(crate) head: String,
    pub(crate) base_branch: String,
    pub(crate) base: String,
    pub(crate) paths: Vec<String>,
}

impl WaveConflict {
    fn of(conflict: &crate::orchestrator::base_advance::preparation::BaseConflict) -> Self {
        let mut paths = conflict.paths.clone();
        paths.sort();
        Self {
            head: conflict.head.clone(),
            base_branch: conflict.base_branch.clone(),
            base: conflict.base_commit.clone(),
            paths,
        }
    }
}

/// Keep the conflict a wave met on its attempt row. Best-effort like the plan:
/// without it the wave still ends `conflicts_with_base`, and only the
/// handed-off node's reviewers go untold.
async fn record_wave_conflict(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    conflict: &WaveConflict,
) {
    let recorded = match serde_json::to_string(conflict) {
        Ok(json) => db
            .execute(
                "UPDATE turn_end_check_attempts SET conflict_json = ?1 WHERE id = ?2 AND job_id = ?3",
                (json.as_str(), attempt_id, job_id),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    };
    if let Err(error) = recorded {
        log::warn!(
            "turn-end checks for job {}: could not record the wave's base conflict ({error}); \
             its reviewers will not hear of it",
            short_id(job_id)
        );
    }
}

/// The base conflict `job_id`'s current review wave ended on, once it ended
/// `conflicts_with_base`. `None` for any other wave, one still moving, and a
/// conflict that went unrecorded.
pub(crate) async fn conflicted_wave(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<WaveConflict>, String> {
    let json = db
        .query_opt(
            "SELECT a.conflict_json
               FROM jobs j JOIN turn_end_check_attempts a ON a.id = j.turn_end_check_attempt_id
              WHERE j.id = ?1 AND a.state = 'conflicts_with_base'",
            (job_id.to_string(),),
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    json.map(|json| serde_json::from_str(&json).map_err(|error| error.to_string()))
        .transpose()
}

/// Append evidence to the exact wave captured before an advance. Updating both
/// columns atomically keeps the row self-contained even if it settles while this
/// write is queued. Lifecycle writes compose their reason with the durable suffix.
pub(crate) async fn record_branch_advance(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    advance: &crate::execution::checks::BranchAdvance,
) -> Result<(), String> {
    let disposition = if advance.supersedes_review() {
        "superseded; cancellation requested"
    } else {
        BRANCH_ADVANCE_KEPT
    };
    let evidence = format!(
        "\n{BRANCH_ADVANCE_PREFIX}{}{BRANCH_ADVANCE_SEPARATOR}{disposition}",
        advance.describe()
    );
    #[cfg(test)]
    branch_advance_pause::wait(attempt_id).await;
    let changed = db
        .execute(
            "UPDATE turn_end_check_attempts
            SET branch_advance_reason = branch_advance_reason || ?1,
                reason = COALESCE(reason,'') || ?1
          WHERE id = ?2 AND job_id = ?3",
            (evidence.as_str(), attempt_id, job_id),
        )
        .await
        .map_err(|error| error.to_string())?;
    if changed != 1 {
        return Err(format!(
            "turn-end attempt {attempt_id} for job {job_id} was not found"
        ));
    }
    Ok(())
}

/// A one-shot pause scoped to one attempt, so concurrent tests never block
/// each other's evidence writes. Dropping the guard always releases the writer.
#[cfg(test)]
mod branch_advance_pause {
    use std::sync::{Arc, Mutex};
    use tokio::sync::Notify;

    struct Pause {
        entered: Notify,
        resume: Notify,
    }

    static PAUSES: Mutex<Vec<(String, Arc<Pause>)>> = Mutex::new(Vec::new());

    pub(super) struct Guard {
        attempt: String,
        pause: Arc<Pause>,
    }

    pub(super) fn hold(attempt: &str) -> Guard {
        let pause = Arc::new(Pause {
            entered: Notify::new(),
            resume: Notify::new(),
        });
        let mut pauses = PAUSES.lock().unwrap();
        assert!(!pauses.iter().any(|(id, _)| id == attempt));
        pauses.push((attempt.to_string(), pause.clone()));
        Guard {
            attempt: attempt.to_string(),
            pause,
        }
    }

    impl Guard {
        pub(super) async fn entered(&self) {
            self.pause.entered.notified().await;
        }
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            PAUSES.lock().unwrap().retain(|(id, _)| id != &self.attempt);
            self.pause.resume.notify_one();
        }
    }

    pub(super) async fn wait(attempt: &str) {
        let pause = {
            let mut pauses = PAUSES.lock().unwrap();
            pauses
                .iter()
                .position(|(id, _)| id == attempt)
                .map(|index| pauses.remove(index).1)
        };
        if let Some(pause) = pause {
            pause.entered.notify_one();
            pause.resume.notified().await;
        }
    }
}

pub fn transition_turn_end_attempt(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    state: &str,
    reason: Option<&str>,
) -> Result<(), String> {
    let dbs = orch.db.clone();
    let job = job_id.to_string();
    let id = attempt_id.to_string();
    let state = state.to_string();
    let reason = reason.map(str::to_string);
    #[cfg(test)]
    if transition_faults::take(&job, &state) {
        return Err(format!("injected {state} write failure for attempt {id}"));
    }
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job)
            .await
            .map_err(|e| e.to_string())?;
        db.write(move |conn| { let job=job.clone(); let id=id.clone(); let state=state.clone(); let reason=reason.clone(); Box::pin(async move {
            // A competing request can share the recovery reservation, but only
            // the slot winner may settle its attempt.
            if matches!(state.as_str(), "claimed" | "superseded") {
                let mut claimed = conn.query(
                    "SELECT 1 FROM check_compile_holds
                     WHERE job_id=?1 AND successor_attempt_id=?2 AND state='rearmed' LIMIT 1",
                    (job.as_str(), id.as_str()),
                ).await?;
                if claimed.next().await?.is_some() {
                    return if state == "claimed" {
                        Err(cairn_core_base::storage::DbError::Row(format!(
                            "compile recovery attempt {id} for job {job} was already claimed"
                        )))
                    } else {
                        Ok(())
                    };
                }
            }
            let mut changed=conn.execute("UPDATE turn_end_check_attempts SET state=?1,reason=NULLIF(COALESCE(?2,'') || branch_advance_reason,''),updated_at=unixepoch()*1000 WHERE id=?3 AND job_id=?4",(state.as_str(),reason.as_deref(),id.as_str(),job.as_str())).await?;
            if changed == 0 {
                use crate::execution::checks_base_compile::store;
                if state == "claimed" {
                    if matches!(store::claim_rearm_conn(conn, &job, &id, chrono::Utc::now().timestamp_millis()).await?, store::ClaimOutcome::Claimed(_)) {
                        changed = conn.execute(
                            "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,created_at,updated_at)
                             VALUES (?1,?2,'claimed',?3,unixepoch()*1000,unixepoch()*1000)",
                            (id.as_str(), job.as_str(), reason.as_deref()),
                        ).await?;
                    }
                } else if matches!(state.as_str(), "superseded" | "withdrawn" | "skipped") {
                    let mut pending = conn.query(
                        "SELECT 1 FROM check_compile_holds
                         WHERE job_id=?1 AND successor_attempt_id=?2 AND state='rearm_pending' LIMIT 1",
                        (job.as_str(), id.as_str()),
                    ).await?;
                    if pending.next().await?.is_some() {
                        return Ok(());
                    }
                }
            }
            if changed != 1 { return Err(cairn_core_base::storage::DbError::Row(format!("turn-end attempt {id} for job {job} was not found"))); }
            if matches!(state.as_str(), "completed" | "cache_covered") {
                crate::execution::checks_base_compile::store::retire_superseded_conn(conn, &job, &id).await?;
            }
            // The in-memory single-flight winner is not necessarily the first
            // requester. Transfer the durable pointer in the same transaction
            // that records its claim so every observer sees the actual owner.
            if state == "claimed" {
                conn.execute(
                    "UPDATE jobs SET turn_end_check_attempt_id=?1 WHERE id=?2",
                    (id.as_str(), job.as_str()),
                ).await?;
                let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state(conn, &job, Some(&state)).await?;
            } else {
                let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state_if_pointed(conn, &job, &id, &state).await?;
                if !matches!(state.as_str(), "requested" | "runtime_started" | "deferred" | "submitted") {
                    promote_prepared_turn_end_attempt(conn, &job).await?;
                }
            }
            Ok::<_,cairn_core_base::storage::DbError>(())
        })}).await.map_err(|e|e.to_string())
    })
}

/// Record `attempt_id` as `failed` for `reason`, but only while it is still
/// moving. The guard of a wave that ended without an outcome calls this, and
/// must never overwrite a terminal state somebody else already wrote, such as
/// the spawn-failure path's own more specific reason. A row that is already
/// terminal, or missing, is not an error.
pub fn abandon_turn_end_attempt(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    reason: &str,
) -> Result<(), String> {
    #[cfg(test)]
    if transition_faults::take(job_id, "abandoned") {
        return Err(format!(
            "injected abandoned-attempt write failure for attempt {attempt_id}"
        ));
    }
    let dbs = orch.db.clone();
    let job = job_id.to_string();
    let id = attempt_id.to_string();
    let reason = reason.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job)
            .await
            .map_err(|e| e.to_string())?;
        db.write(move |conn| {
            let (job, id, reason) = (job.clone(), id.clone(), reason.clone());
            Box::pin(async move {
                let abandoned = conn
                    .execute(
                        "UPDATE turn_end_check_attempts SET state='failed',reason=?1 || branch_advance_reason,updated_at=unixepoch()*1000
                          WHERE id=?2 AND job_id=?3
                            AND state IN ('requested','claimed','runtime_started','deferred','submitted')",
                        (reason.as_str(), id.as_str(), job.as_str()),
                    )
                    .await?;
                if abandoned > 0 {
                    let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state_if_pointed(
                        conn, &job, &id, "failed",
                    )
                    .await?;
                    promote_prepared_turn_end_attempt(conn, &job).await?;
                }
                Ok(())
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

/// A test-only fault seam on the attempt-state writes. Keyed by job id, because
/// the attempt id a turn end mints is not known to the test in advance; a test
/// that injects a fault gives its job an id no concurrently running test uses.
/// `abandoned` names the guard's conditional write.
#[cfg(test)]
pub(crate) mod transition_faults {
    use std::sync::Mutex;

    static FAULTS: Mutex<Vec<(String, String, usize)>> = Mutex::new(Vec::new());

    /// Fail the next `times` writes of `state` for `job_id`'s attempts.
    pub(crate) fn fail(job_id: &str, state: &str, times: usize) {
        FAULTS
            .lock()
            .unwrap()
            .push((job_id.to_string(), state.to_string(), times));
    }

    pub(super) fn take(job_id: &str, state: &str) -> bool {
        let mut faults = FAULTS.lock().unwrap_or_else(|p| p.into_inner());
        let Some(fault) = faults
            .iter_mut()
            .find(|(job, s, left)| job == job_id && s == state && *left > 0)
        else {
            return false;
        };
        fault.2 -= 1;
        true
    }
}

pub async fn current_turn_end_attempt(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<TurnEndAttempt>, String> {
    db.read(|conn| { let job=job_id.to_string(); Box::pin(async move {
        let mut rows=conn.query("SELECT a.id,a.state,a.reason,a.created_at,a.updated_at FROM jobs j LEFT JOIN turn_end_check_attempts a ON a.id=j.turn_end_check_attempt_id WHERE j.id=?1",(job.as_str(),)).await?;
        let Some(row)=rows.next().await? else{return Ok(None)}; let (Some(id),Some(state))=(row.opt_text(0)?,row.opt_text(1)?) else{return Ok(None)};
        Ok(Some(TurnEndAttempt{id,state,reason:row.opt_text(2)?,created_at:row.opt_i64(3)?.unwrap_or_default(),updated_at:row.opt_i64(4)?.unwrap_or_default()}))
    })}).await.map_err(|e|e.to_string())
}

/// The reason a turn-end attempt is failed with when the process that owned it
/// is gone. The startup re-arm reads it as "this wave was interrupted and is
/// owed", which is how a wave cut off by a restart is told apart from one that
/// is merely slow or hung in the current process (cairn/4690's case): only
/// the reconciliation below ever writes it, and only for a previous process's
/// attempts.
pub(crate) const RESTART_INTERRUPTED_REASON: &str =
    "host restarted before the turn-end check attempt reached a durable terminal state";

/// The reason a wave opens with when this runner's own stop cancelled some of
/// its lanes before they produced a verdict. The wave got as far as settling,
/// so the startup reconciliation never sees it moving; this prefix is how the
/// next boot still knows it is owed.
pub(crate) const RUNNER_STOP_CANCELLED_REASON: &str = "the runner stopped while the check wave ran";

/// Whether an attempt in `state` with `reason` was cut short by a restart and
/// so is owed a fresh wave at the next boot: either the reconciliation failed
/// it because its process is gone, or it settled itself while the runner was
/// stopping, with lanes the stop cancelled.
pub(crate) fn attempt_interrupted_by_restart(state: &str, reason: Option<&str>) -> bool {
    state == "failed"
        && reason.is_some_and(|reason| {
            reason.split(BRANCH_ADVANCE_SUFFIX).next() == Some(RESTART_INTERRUPTED_REASON)
                || reason.starts_with(RUNNER_STOP_CANCELLED_REASON)
        })
}

const BRANCH_ADVANCE_SUFFIX: &str = "\nBranch advance: ";

/// [`attempt_interrupted_by_restart`] as a SQL condition over the
/// `turn_end_check_attempts` row aliased `alias`, for a query that must pick
/// out the same attempts before reading them.
pub(crate) fn attempt_interrupted_by_restart_sql(alias: &str) -> String {
    let literal = |text: &str| text.replace('\'', "''").replace('\n', "' || char(10) || '");
    let prefix = |text: &str| {
        format!(
            "substr({alias}.reason, 1, {}) = '{}'",
            text.chars().count(),
            literal(text)
        )
    };
    format!(
        "({alias}.state = 'failed' AND ({alias}.reason = '{interrupted}' OR {advanced} OR {stopped}))",
        interrupted = literal(RESTART_INTERRUPTED_REASON),
        advanced = prefix(&format!(
            "{RESTART_INTERRUPTED_REASON}{BRANCH_ADVANCE_SUFFIX}"
        )),
        stopped = prefix(RUNNER_STOP_CANCELLED_REASON),
    )
}

/// A lane a wave planned and Cairn cancelled before it produced a verdict on
/// the wave's head.
///
/// A cancellation records no check row, by design: it says nothing about the
/// tree or a machine. So the lane's newest row is an earlier tree's, and a
/// reader that takes "no row on this head" to mean "not part of the wave"
/// reports that earlier row as the head's state. The wave keeps these on its
/// attempt row (`cancelled_lanes_json`) for the delivered notice to name.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CancelledLane {
    pub name: String,
    /// The lane's input hash at the wave's head: a row recorded at these
    /// inputs answers the lane whenever it was recorded.
    pub input_hash: String,
    /// Why Cairn cancelled it, as the clause after "cancelled: ".
    pub cause: String,
}

/// Every lane among `outcomes` (in plan order, beside `plans`) that ended
/// cancelled, without a verdict.
///
/// While this runner is stopping, a lane that ended without a verdict and
/// without a recorded observation was ended by the stop, whatever shape the
/// ending took on the way out (a persistence task the shutdown aborted, a
/// result lost with its link), the same rule the main cadence applies. A lane
/// that was never offered to placement, or that the breaker holds, is waiting
/// on its own cause and is not a casualty of the stop.
fn cancelled_lanes(
    plans: &[(CheckPlan, String)],
    outcomes: &[CheckOutcome],
    runner_stopping: bool,
) -> Vec<CancelledLane> {
    plans
        .iter()
        .zip(outcomes)
        .filter_map(|((_, input_hash), outcome)| {
            let cause = match outcome.failure_kind {
                Some(CheckFailureKind::BaseCompileHeld) => return None,
                Some(CheckFailureKind::Cancelled) => match &outcome.cancelled {
                    Some(cause) => cause.sentence(),
                    None => outcome
                        .not_recorded
                        .as_deref()
                        .and_then(|reason| reason.strip_prefix("cancelled: "))
                        .unwrap_or("cause not recorded")
                        .to_string(),
                },
                Some(_)
                    if super::checks::StopEnding::of(outcome).ended_by_stop(runner_stopping) =>
                {
                    cairn_fleet::execution_lifetime::CancelCause::RunnerStopping.sentence()
                }
                _ => return None,
            };
            Some(CancelledLane {
                name: outcome.name.clone(),
                input_hash: input_hash.clone(),
                cause,
            })
        })
        .collect()
}

/// The terminal reason of a wave that cancelled `cancelled` of its `planned`
/// lanes: how many, which, and who re-runs them.
fn lanes_cancelled_reason(
    cancelled: &[CancelledLane],
    planned: usize,
    by_runner_stop: bool,
) -> String {
    let names = cancelled
        .iter()
        .map(|lane| lane.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let count = cancelled.len();
    if by_runner_stop {
        format!(
            "{RUNNER_STOP_CANCELLED_REASON}: {count} of {planned} lane(s) cancelled with no \
             verdict ({names}); the next boot re-runs this wave"
        )
    } else {
        let causes = cancelled
            .iter()
            .map(|lane| format!("{}: {}", lane.name, lane.cause))
            .collect::<Vec<_>>()
            .join("; ");
        format!(
            "check wave delivered with {count} of {planned} lane(s) cancelled before a verdict \
             ({causes}); they run again on the next wave for this tree"
        )
    }
}

/// Keep the wave's cancelled lanes on its attempt row, BEFORE its notice is
/// delivered: the notice renders when it is consumed, which may be the next
/// boot, and reads them from here. Unlike the plan, a failure here fails the
/// wave, because delivering without it would announce the lanes' earlier rows
/// as this head's verdicts.
async fn record_cancelled_lanes(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    lanes: &[CancelledLane],
) -> Result<(), String> {
    let json = serde_json::to_string(lanes).map_err(|error| error.to_string())?;
    db.execute(
        "UPDATE turn_end_check_attempts SET cancelled_lanes_json = ?1
          WHERE id = ?2 AND job_id = ?3",
        (json.as_str(), attempt_id, job_id),
    )
    .await
    .map(|_| ())
    .map_err(|error| {
        format!(
            "could not record the wave's cancelled lanes ({error}); delivering nothing rather \
             than a notice that would read their earlier rows as this head's"
        )
    })
}

/// Keep when the wave's lanes reached the fleet, how long it deferred to its
/// node first, and the budget its commit declared. A measurement only: a
/// failure here is logged and the wave goes on.
async fn record_wave_submission(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    settle_ms: u64,
    submitted_at_ms: u64,
    budget_ms: Option<u64>,
) {
    if let Err(error) = db
        .execute(
            "UPDATE turn_end_check_attempts
                SET settle_ms = ?1, lanes_submitted_at_ms = ?2, budget_ms = ?3
              WHERE id = ?4 AND job_id = ?5",
            (
                settle_ms as i64,
                submitted_at_ms as i64,
                budget_ms.map(|ms| ms as i64),
                attempt_id,
                job_id,
            ),
        )
        .await
    {
        log::warn!(
            "turn-end checks for job {}: could not record the wave's submission time: {error}",
            short_id(job_id)
        );
    }
}

/// Keep when the wave's last lane returned and the observations its submitted
/// lanes recorded. Written before the notice is delivered, because the notice
/// renders its budget line from here when it is read.
async fn record_wave_finish(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    finished_at_ms: u64,
    observation_ids: &[String],
) {
    let ids = serde_json::to_string(observation_ids).unwrap_or_else(|_| "[]".to_string());
    if let Err(error) = db
        .execute(
            "UPDATE turn_end_check_attempts
                SET lanes_finished_at_ms = ?1, lane_observations_json = ?2
              WHERE id = ?3 AND job_id = ?4",
            (finished_at_ms as i64, ids.as_str(), attempt_id, job_id),
        )
        .await
    {
        log::warn!(
            "turn-end checks for job {}: could not record the wave's finish time: {error}",
            short_id(job_id)
        );
    }
}

/// One review wave's wall clock, as its attempt row and its lanes'
/// observations recorded it. The wall runs from the lanes' submission to the
/// last one's return: queue and capacity waits are placement's and count; the
/// settle wait before submission is the node's own activity and does not.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct WaveTiming {
    pub(crate) settle_ms: Option<u64>,
    pub(crate) submitted_at_ms: u64,
    pub(crate) finished_at_ms: u64,
    pub(crate) budget_ms: Option<u64>,
    pub(crate) lanes: Vec<WaveLaneTiming>,
}

/// One submitted lane's share of the wave, from its observation row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct WaveLaneTiming {
    pub(crate) name: String,
    /// The cell that ran it; lanes of one cell run one after another.
    pub(crate) slot: Option<String>,
    /// `execution_warmth` as the executor reported it.
    pub(crate) warmth: Option<String>,
    /// Units cargo compiled beyond the workspace's own crates: registry and git
    /// dependencies. A warm cell compiles none unless the lockfile moved, so
    /// this, not the slot's label, is what says a placement missed its warmth.
    pub(crate) dependency_units: Option<u64>,
    pub(crate) started_at_ms: Option<u64>,
    pub(crate) finished_at_ms: Option<u64>,
    pub(crate) compile_ms: Option<u64>,
    pub(crate) test_ms: Option<u64>,
}

/// The finished wave behind the job's current attempt, or `None` while it
/// runs, when it submitted nothing, or for an attempt older than the columns.
async fn recorded_wave_timing(db: &LocalDb, job_id: &str) -> Option<WaveTiming> {
    let job = job_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let unsigned = |value: Option<i64>| value.map(|value| value.max(0) as u64);
            let (mut timing, ids) = {
                let mut rows = conn
                    .query(
                        "SELECT a.settle_ms, a.lanes_submitted_at_ms, a.lanes_finished_at_ms,
                                a.budget_ms, a.lane_observations_json
                           FROM jobs j JOIN turn_end_check_attempts a
                             ON a.id = j.turn_end_check_attempt_id
                          WHERE j.id = ?1",
                        (job.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let (Some(submitted), Some(finished)) = (row.opt_i64(1)?, row.opt_i64(2)?) else {
                    return Ok(None);
                };
                (
                    WaveTiming {
                        settle_ms: unsigned(row.opt_i64(0)?),
                        submitted_at_ms: submitted.max(0) as u64,
                        finished_at_ms: finished.max(0) as u64,
                        budget_ms: unsigned(row.opt_i64(3)?),
                        lanes: Vec::new(),
                    },
                    row.opt_text(4)?.unwrap_or_else(|| "[]".to_string()),
                )
            };
            let mut lanes = conn
                .query(
                    "SELECT o.executor_slot_id, o.executor_started_at_unix_ms,
                            o.executor_finished_at_unix_ms, o.phase_compile_ms, o.phase_test_ms,
                            o.check_name, o.execution_warmth, o.phase_passes_json
                       FROM check_result_observations o
                      WHERE o.id IN (SELECT value FROM json_each(?1))
                      ORDER BY o.executor_started_at_unix_ms",
                    (ids.as_str(),),
                )
                .await?;
            while let Some(lane) = lanes.next().await? {
                timing.lanes.push(WaveLaneTiming {
                    name: lane.opt_text(5)?.unwrap_or_default(),
                    slot: lane.opt_text(0)?,
                    warmth: lane.opt_text(6)?,
                    dependency_units: lane
                        .opt_text(7)?
                        .as_deref()
                        .and_then(dependency_units_compiled),
                    started_at_ms: unsigned(lane.opt_i64(1)?),
                    finished_at_ms: unsigned(lane.opt_i64(2)?),
                    compile_ms: unsigned(lane.opt_i64(3)?),
                    test_ms: unsigned(lane.opt_i64(4)?),
                });
            }
            Ok::<_, cairn_core_base::storage::DbError>(Some(timing))
        })
    })
    .await
    .ok()
    .flatten()
}

/// Dependency units a lane's passes compiled, from its stored
/// `phase_passes_json`: each pass's progress lines less its workspace crates'
/// lines (`localUnits`). Line counts on both sides, because one workspace
/// crate can print two lines. `None` when the lane recorded no passes or a
/// pass did not count its local lines, so an older runner never reads as a
/// miss.
fn dependency_units_compiled(passes_json: &str) -> Option<u64> {
    let passes: Vec<crate::execution::check_parsers::CheckPhasePass> =
        serde_json::from_str(passes_json).ok()?;
    if passes.is_empty() {
        return None;
    }
    passes
        .iter()
        .map(|pass| {
            pass.local_units
                .map(|local| pass.compiled_units.saturating_sub(local))
        })
        .sum()
}

/// A lane that did not find its build warm, judged by what it compiled.
fn placement_miss(lane: &WaveLaneTiming) -> Option<String> {
    let name = if lane.name.is_empty() {
        "a lane"
    } else {
        lane.name.as_str()
    };
    if lane.warmth.as_deref() == Some("cold") {
        return Some(format!("placement miss: {name} ran in a cold cell"));
    }
    match lane.dependency_units {
        Some(units) if units > 0 => Some(format!(
            "placement miss: {name} compiled {units} dependency unit(s) (a warm cell compiles none unless Cargo.lock moved)"
        )),
        _ => None,
    }
}

fn seconds(ms: u64) -> String {
    format!("{} s", (ms + 500) / 1_000)
}

/// The wave's wall time against its budget, with the critical cell's split:
/// `Wave wall 143 s of 120 s budget (+23 s over) · critical cell: queue 12 s
/// · compile 71 s · test 60 s · settle 41 s, not charged`. The critical cell
/// is the one whose last lane returned last, so its split says which phase
/// owns an overrun. `None` without a budget. Never changes a wake: it is a
/// measurement beside the verdicts, not one of them.
pub(crate) fn wave_budget_line(timing: &WaveTiming) -> Option<String> {
    let budget = timing.budget_ms?;
    let wall = timing.finished_at_ms.saturating_sub(timing.submitted_at_ms);
    let standing = if wall > budget {
        format!("+{} over", seconds(wall - budget))
    } else {
        "within budget".to_string()
    };
    let mut parts = vec![format!(
        "Wave wall {} of {} budget ({standing})",
        seconds(wall),
        seconds(budget)
    )];
    // Lanes without a recorded cell each stand alone.
    let mut cells: std::collections::BTreeMap<String, Vec<&WaveLaneTiming>> =
        std::collections::BTreeMap::new();
    for (index, lane) in timing.lanes.iter().enumerate() {
        let key = lane.slot.clone().unwrap_or_else(|| format!("\u{0}{index}"));
        cells.entry(key).or_default().push(lane);
    }
    let critical = cells
        .values()
        .filter(|lanes| lanes.iter().any(|lane| lane.finished_at_ms.is_some()))
        .max_by_key(|lanes| lanes.iter().filter_map(|lane| lane.finished_at_ms).max());
    if let Some(lanes) = critical {
        let mut split = Vec::new();
        if let Some(started) = lanes.iter().filter_map(|lane| lane.started_at_ms).min() {
            split.push(format!(
                "queue {}",
                seconds(started.saturating_sub(timing.submitted_at_ms))
            ));
        }
        let sum = |pick: fn(&WaveLaneTiming) -> Option<u64>| -> Option<u64> {
            lanes
                .iter()
                .filter_map(|lane| pick(lane))
                .reduce(|a, b| a + b)
        };
        if let Some(compile) = sum(|lane| lane.compile_ms) {
            split.push(format!("compile {}", seconds(compile)));
        }
        if let Some(test) = sum(|lane| lane.test_ms) {
            split.push(format!("test {}", seconds(test)));
        }
        if !split.is_empty() {
            parts.push(format!("critical cell: {}", split.join(" · ")));
        }
    }
    if let Some(settle) = timing.settle_ms {
        parts.push(format!("settle {}, not charged", seconds(settle)));
    }
    parts.extend(timing.lanes.iter().filter_map(placement_miss));
    Some(parts.join(" · "))
}

pub(crate) async fn reconcile_turn_end_attempts_on_startup(orch: &Orchestrator) {
    const REASON: &str = RESTART_INTERRUPTED_REASON;
    for db in orch.db.all_dbs().await {
        if let Err(error)=db.write(|conn| Box::pin(async move {
            let mut rows = conn.query("UPDATE turn_end_check_attempts SET state='failed',reason=?1 || branch_advance_reason,updated_at=unixepoch()*1000 WHERE state IN ('requested','claimed','runtime_started','deferred','submitted') RETURNING id, job_id",(REASON,)).await?;
            let mut failed = Vec::new();
            while let Some(row) = rows.next().await? { failed.push((row.text(0)?, row.text(1)?)); }
            drop(rows);
            for (id, job) in &failed {
                // An interrupted pre-arm request is independently recoverable,
                // including when an older wave owned the pointer at shutdown.
                // The guard only reads the job's current turn (a pre-arm request
                // carries its turn's id), so no notification input moves here.
                conn.execute(
                    "UPDATE jobs SET turn_end_check_attempt_id=?2
                       WHERE id=?1 AND current_turn_id=?2",
                    (job.as_str(), id.as_str()),
                ).await?;
                let _ = cairn_db::stored_status::jobs::set_turn_end_attempt_state_if_pointed(conn, job, id, "failed").await?;
            }
            Ok::<_,cairn_core_base::storage::DbError>(())
        })).await { log::warn!("startup turn-end attempt reconciliation failed: {error}"); }
    }
}

/// Background entry point: run the affected turn-end checks for a job under the
/// single-flight slot the caller ([`spawn_turn_end_checks`] in lifecycle)
/// claimed, then finish the slot with the wave's terminal state. Every path out
/// of here, including a panic, releases the slot through the guard.
pub(crate) async fn run_turn_end_checks(orch: Orchestrator, job_id: String, slot: TurnEndSlot) {
    let attempt_id = slot.attempt_id().to_string();
    let mut pin_bump_lanes = None;
    let result =
        match transition_turn_end_attempt(&orch, &job_id, &attempt_id, "runtime_started", None) {
            Ok(()) => {
                run_turn_end_checks_inner(
                    &orch,
                    &job_id,
                    &attempt_id,
                    slot.cancel(),
                    &mut pin_bump_lanes,
                )
                .await
            }
            Err(error) => Err(error),
        };
    // The wave holds its slot until its `pinBump` lanes have recorded too, so a
    // checks-settled wait never reads a bump as settled while they still run.
    // A withdrawn or cancelled wave's verdicts would validate a tree nobody
    // will review again, so its lanes are dropped, which aborts them.
    if let Some(lanes) = pin_bump_lanes {
        if !matches!(
            result,
            Ok(TurnEndDisposition::Withdrawn(_) | TurnEndDisposition::Cancelled(_))
        ) {
            tokio::select! {
                biased;
                reason = slot.cancel().cancelled() => log::info!(
                    "turn-end checks for job {}: abandoning its pinBump lanes because {}",
                    short_id(&job_id),
                    reason.describe()
                ),
                () = lanes.finish() => {}
            }
        }
    }
    // A head that owes no review ends the job's deferral as surely as a wave
    // that took admission: there is nothing left for the gate to be waiting on.
    if matches!(
        result,
        Ok(TurnEndDisposition::Skipped(_)
            | TurnEndDisposition::CacheCovered(_)
            | TurnEndDisposition::Withdrawn(_))
    ) {
        orch.review_deferrals.close(&job_id);
    }
    let (state, reason) = match result {
        Ok(disposition) => disposition.terminal(),
        Err(error) => {
            log::warn!("turn-end checks for job {}: {}", short_id(&job_id), error);
            ("failed", error)
        }
    };
    slot.finish(state, &reason).await;
}

/// The status board a review wave narrates its members on.
///
/// Every transition both advances the node's check-status generation, so the
/// next read recomputes, and announces a `check_result_cache` change, which is
/// what a live view (the desktop checks panel) refetches on. A view does not
/// poll while no lane reads as running, so without the announcement an open
/// panel would keep the members it saw queued at submission for the whole
/// wave. A member makes about two transitions, so the rate is trivial.
pub(crate) fn review_wave_board(
    orch: &Orchestrator,
    job_id: &str,
    plans: &[(CheckPlan, String)],
) -> CheckStatusBoard {
    let orch = orch.clone();
    let job_id = job_id.to_string();
    CheckStatusBoard::for_review_wave(plans, move || {
        orch.invalidate_node_check_status(&job_id, "turn-end-wave-progress");
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::check_result_cache_db_change("update", Some(&job_id), None),
        );
    })
}

/// What follows a released slot: the successor the wave owes, then the review
/// readiness and checks-settled edges that a finished wave feeds.
///
/// The successor is armed first, so a waiter the settled edge wakes sees the
/// successor's wave in flight rather than a node with nothing owed.
pub(crate) async fn settle_released_turn_end_slot(
    orch: &Orchestrator,
    job_id: &str,
    successor: TurnEndSuccessor,
) {
    crate::orchestrator::lifecycle::arm_turn_end_successor(orch, job_id, successor).await;
    // Failures of both are logged; the next turn end or wave release retries.
    let _ = crate::execution::checks_base_compile::recheck_compile_holds(orch, None, Some(job_id))
        .await;
    if let Some(issue_id) = issue_id_for_job(&orch.db.local, job_id).await {
        crate::orchestrator::lifecycle::evaluate_review_readiness(orch, &issue_id).await;
    }
    let _ = crate::orchestrator::wakes::route_checks_settled_edge(orch, job_id).await;
}

/// What delivering one completed wave's outcomes decided: the identity it was
/// keyed on, whether any lane carried a genuine verdict against the change, and
/// the delivery and effective wake level the attention ledger admitted.
#[derive(Debug)]
struct TurnCheckOutcomeDelivery {
    fingerprint: Option<String>,
    any_genuine_failed: bool,
    delivery: TurnCheckDelivery,
    wake: Option<attention_push::Wake>,
}

/// The two identities of one turn-end notice, stored together as the push's
/// fingerprint under `turn-checks:<uri>`.
///
/// `state` ([`turn_check_fingerprint`]) is the sealed tree plus each lane's
/// actionable verdict: a wave equal to the last notice on it is not delivered
/// at all. `news` ([`turn_check_news`]) is what the notice tells its node, with
/// no tree in it: each lane's actionable verdict and, for a red test lane, its
/// failing test identities with their failure signatures. A notice whose state
/// moved (a base advance re-runs every lane on a new tree) but whose news did
/// not is delivered passively, because the node has already read that list.
///
/// Whether a red is the branch's own ([`crate::execution::checks_base`]) is
/// deliberately not an input: a wake's silence must never read as an
/// attribution claim.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct TurnCheckNotice {
    state: Option<String>,
    news: Option<String>,
    /// Whether the notice carried a genuine red, so the next one can tell a
    /// recovery (which wakes) from green after green (which does not).
    red: bool,
}

impl TurnCheckNotice {
    fn of(tree_hash: &str, outcomes: &[CheckOutcome]) -> Self {
        Self {
            state: turn_check_fingerprint(tree_hash, outcomes),
            news: turn_check_news(outcomes),
            red: outcomes.iter().any(CheckOutcome::is_genuine_failure),
        }
    }

    /// The stored form: `<state|-> news=<news|-> red=<0|1>`. Neither hash
    /// contains a space.
    fn stored(&self) -> String {
        format!(
            "{} news={} red={}",
            self.state.as_deref().unwrap_or("-"),
            self.news.as_deref().unwrap_or("-"),
            u8::from(self.red)
        )
    }

    /// Reads [`Self::stored`]. A fingerprint written before `news` existed is a
    /// bare state hash; it parses with no news, so the first notice after it
    /// is treated as changed rather than silently passive.
    fn parse(stored: Option<&str>) -> Self {
        let mut notice = Self::default();
        let Some(stored) = stored else {
            return notice;
        };
        let known = |value: &str| (value != "-" && !value.is_empty()).then(|| value.to_string());
        for (index, token) in stored.split_whitespace().enumerate() {
            if let Some(news) = token.strip_prefix("news=") {
                notice.news = known(news);
            } else if let Some(red) = token.strip_prefix("red=") {
                notice.red = red == "1";
            } else if index == 0 {
                notice.state = known(token);
            }
        }
        notice
    }
}

/// The single seam from a wave's outcomes to its attention delivery. Both the
/// wake level and the wake identity are derived here, from the same outcomes,
/// so a test that drives this function exercises exactly the composition a
/// settled wave does.
async fn deliver_turn_check_outcomes(
    db: &LocalDb,
    recipient: &str,
    checks_uri: &str,
    tree_hash: &str,
    sealed_commit: &str,
    outcomes: &[CheckOutcome],
) -> Result<TurnCheckOutcomeDelivery, String> {
    // The wake decision keys on GENUINE failures only. An infrastructure failure
    // is a fact about Cairn, not a verdict about this change, so rousing the
    // author for one asks them to fix something they have no standing to touch —
    // and because it re-executes on every evaluation, it asks repeatedly. That is
    // the loop this cadence kept generating (CAIRN-3245).
    let notice = TurnCheckNotice::of(tree_hash, outcomes);
    // A warning is passive and independent of the verdict notice. It must
    // neither impersonate a recovery nor hide an actual red-to-green change.
    let warning_delivery = if let Some(warning) = configuration_warning_notice(outcomes) {
        let key = format!("turn-checks-configuration:{checks_uri}");
        Some(persist_check_delivery_under(db, recipient, checks_uri, &key, &warning, true).await?)
    } else {
        None
    };
    if !notice.red
        && outcomes
            .iter()
            .any(|outcome| outcome.failure_kind == Some(CheckFailureKind::BaseCompileHeld))
    {
        // A hold neither answers a previous branch red nor replaces a wake
        // owed for one, so it never touches `turn-checks:<uri>`. The builder
        // is still told, once and passively, under a key of its own: silence
        // at turn end reads as "still running" or as green.
        let held = held_notice(db, recipient, sealed_commit, outcomes).await;
        let key = format!("turn-checks-held:{checks_uri}");
        let (delivery, wake) =
            persist_check_delivery_under(db, recipient, checks_uri, &key, &held, true).await?;
        return Ok(TurnCheckOutcomeDelivery {
            fingerprint: notice.state,
            any_genuine_failed: false,
            delivery: match delivery {
                TurnCheckDelivery::Deliver(_) => TurnCheckDelivery::Deliver("held"),
                suppressed => suppressed,
            },
            wake,
        });
    }
    let has_verdict = notice.red || outcomes.iter().any(|outcome| outcome.passed);
    let (delivery, wake) = if !has_verdict && warning_delivery.is_some() {
        // No verdict from any lane: leave the latest actionable notice alone.
        (TurnCheckDelivery::Suppress, None)
    } else {
        persist_turn_check_delivery(db, recipient, checks_uri, &notice).await?
    };
    let (delivery, wake) = match (delivery, warning_delivery) {
        (TurnCheckDelivery::Suppress, Some((TurnCheckDelivery::Deliver(_), warning_wake))) => (
            TurnCheckDelivery::Deliver("configuration warning"),
            warning_wake,
        ),
        (delivery, _) => (delivery, wake),
    };
    Ok(TurnCheckOutcomeDelivery {
        any_genuine_failed: notice.red,
        fingerprint: notice.state,
        delivery,
        wake,
    })
}

/// One handoff lane's verdict, delivered to its node through the same notice
/// identity and wake rule as a turn-end wave, under a key of its own per
/// suite (`handoff-checks:<uri>#<suite>`): handoff lanes settle one at a time,
/// so each is compared with what the node was last told about that suite.
pub(crate) async fn deliver_handoff_outcome(
    db: &LocalDb,
    recipient: &str,
    checks_uri: &str,
    suite: &str,
    tree_hash: &str,
    outcome: CheckOutcome,
) -> Result<Option<attention_push::Wake>, String> {
    let notice = TurnCheckNotice::of(tree_hash, std::slice::from_ref(&outcome));
    let key = format!("handoff-checks:{checks_uri}#{suite}");
    let (_, wake) =
        persist_check_delivery_under(db, recipient, checks_uri, &key, &notice, false).await?;
    Ok(wake)
}

/// The identity of a held wave's notice: each held lane with the main
/// observations its durable holds on `sealed_commit` cite. A wave that holds
/// the same lanes on the same evidence is not news, whatever tree it sealed or
/// whatever its green lanes said. A lane whose hold record cannot be read is
/// identified by its hold line instead, which cites the same observation.
async fn held_notice(
    db: &LocalDb,
    recipient: &str,
    sealed_commit: &str,
    outcomes: &[CheckOutcome],
) -> TurnCheckNotice {
    let records =
        crate::execution::checks_base_compile::store::held_for_head(db, recipient, sealed_commit)
            .await
            .unwrap_or_else(|error| {
                log::warn!(
            "turn-end checks for job {}: hold records unreadable, identifying held lanes by \
             their lines: {error}",
            short_id(recipient)
        );
                Vec::new()
            });
    let mut lanes: Vec<(&str, Vec<String>)> = outcomes
        .iter()
        .filter(|outcome| outcome.failure_kind == Some(CheckFailureKind::BaseCompileHeld))
        .map(|outcome| {
            let mut cited: Vec<String> = records
                .iter()
                .filter(|record| record.key.check_name == outcome.name)
                .map(|record| record.evidence.observation_id.clone())
                .collect();
            if cited.is_empty() {
                cited.push(format!(
                    "line:{:x}",
                    Sha256::digest(outcome.output_tail.as_bytes())
                ));
            }
            cited.sort();
            cited.dedup();
            (outcome.name.as_str(), cited)
        })
        .collect();
    lanes.sort();
    let identity = serde_json::to_vec(&("held-v1", &lanes))
        .ok()
        .map(|payload| format!("sha256:{:x}", Sha256::digest(payload)));
    TurnCheckNotice {
        state: identity.clone(),
        news: identity,
        red: false,
    }
}

fn configuration_warning_notice(outcomes: &[CheckOutcome]) -> Option<TurnCheckNotice> {
    let mut warnings: Vec<_> = outcomes
        .iter()
        .filter(|outcome| outcome.failure_kind == Some(CheckFailureKind::UnknownExecutorName))
        .map(|outcome| (outcome.name.as_str(), outcome.output_tail.as_str()))
        .collect();
    if warnings.is_empty() {
        return None;
    }
    warnings.sort_unstable();
    let payload = serde_json::to_vec(&warnings).ok()?;
    let identity = format!("sha256:{:x}", Sha256::digest(payload));
    Some(TurnCheckNotice {
        state: Some(identity.clone()),
        news: Some(identity),
        red: false,
    })
}

async fn persist_turn_check_delivery(
    db: &LocalDb,
    recipient: &str,
    checks_uri: &str,
    notice: &TurnCheckNotice,
) -> Result<(TurnCheckDelivery, Option<attention_push::Wake>), String> {
    let key = format!("turn-checks:{checks_uri}");
    persist_check_delivery_under(db, recipient, checks_uri, &key, notice, false).await
}

/// Records `notice` under `key` unless it equals the last one there. A
/// `passive_only` notice is never pushed above `Passive`: it carries nothing
/// that should cost the node a turn.
async fn persist_check_delivery_under(
    db: &LocalDb,
    recipient: &str,
    checks_uri: &str,
    key: &str,
    notice: &TurnCheckNotice,
    passive_only: bool,
) -> Result<(TurnCheckDelivery, Option<attention_push::Wake>), String> {
    let key = key.to_string();
    let latest = attention_push::latest_push_fingerprint(db, recipient, &key)
        .await
        .map_err(|error| format!("failed to read turn-check fingerprint: {error}"))?
        .map(|stored| TurnCheckNotice::parse(stored.as_deref()));
    let delivery = turn_check_delivery(
        latest.as_ref().map(|previous| previous.state.as_deref()),
        notice.state.as_deref(),
        notice.red,
    );
    if delivery == TurnCheckDelivery::Suppress {
        return Ok((delivery, None));
    }
    let mut wake = if passive_only {
        attention_push::Wake::Passive
    } else {
        notice_wake(latest.as_ref(), notice)
    };
    // The push supersedes an undelivered same-key row in place, wake level
    // included. An unchanged notice must not demote a wake the node has not
    // read yet: it is the same news, still owed.
    if wake == attention_push::Wake::Passive && !passive_only {
        let canonical_key = cairn_uri::canonicalize_uri_identity(&key);
        let pending_wake = attention_push::list_pending(db, recipient)
            .await
            .map_err(|error| format!("failed to read pending turn-check push: {error}"))?
            .into_iter()
            .any(|push| push.key == canonical_key && push.wake != attention_push::Wake::Passive);
        if pending_wake {
            wake = attention_push::Wake::Wake;
        }
    }
    // CAIRN-4665, and the exact line that caused cairn/4658. A turn-end wave is
    // spawned at a turn boundary and can settle a cold cargo build later — 28
    // minutes later, in the specimen — by which time its recipient's execution
    // may have failed AND been superseded AND had its successor adopt its head.
    // Delivering this at `Wake` resurrected the dead builder.
    //
    // The push is still WRITTEN, at `Passive`: the verdict stays readable at the
    // node's `/checks` and in the attention ledger, so the attention is consumed
    // and inspectable rather than silently dropped. It simply cannot rouse.
    //
    // The fence must be HERE, at delivery, and not at spawn: the whole
    // failure-and-successor sequence happened inside the check window, so a
    // guard that refused to START checks for a dead node would have arrived
    // half an hour late.
    let wake = match crate::execution::canonical::fence_for_job(db, recipient).await {
        Ok(fence) if fence.is_superseded() => {
            log::info!(
                "canonical_fence: turn-check verdict for superseded job {} recorded passively \
                 rather than waking it",
                short_id(recipient)
            );
            attention_push::Wake::Passive
        }
        Ok(_) => wake,
        Err(error) => {
            log::warn!(
                "canonical_fence: could not read lineage for {}; recording the turn-check verdict \
                 passively rather than risking a resurrection: {error}",
                short_id(recipient)
            );
            attention_push::Wake::Passive
        }
    };
    let stored = notice.stored();
    let (_, effective_wake) = attention_push::push_with_fingerprint(
        db,
        recipient,
        checks_uri,
        wake,
        attention_push::Boundary::Event,
        &key,
        Some(&stored),
    )
    .await
    .map_err(|error| format!("failed to queue turn-check results push: {error}"))?;
    Ok((delivery, Some(effective_wake)))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TurnCheckDelivery {
    Suppress,
    Deliver(&'static str),
}

fn turn_check_delivery(
    latest: Option<Option<&str>>,
    fingerprint: Option<&str>,
    any_genuine_failed: bool,
) -> TurnCheckDelivery {
    let Some(fingerprint) = fingerprint else {
        return TurnCheckDelivery::Deliver("ambiguous/fail-open");
    };
    if latest.flatten() == Some(fingerprint) {
        return TurnCheckDelivery::Suppress;
    }
    if !any_genuine_failed {
        TurnCheckDelivery::Deliver("green")
    } else if latest.is_none() {
        TurnCheckDelivery::Deliver("new")
    } else {
        TurnCheckDelivery::Deliver("changed")
    }
}

/// Signal every in-flight turn-end (`when:review`) check suite belonging to
/// `issue_id` to quit. Fired when the issue reaches a terminal (merged/closed)
/// state: the PR the suite was validating is resolved, so a minutes-long review
/// run against it is wasted work (CAIRN-2648). Best-effort — enumerates the issue's
/// jobs from `db` (the issue's owning database) and pulls each one's cancellation
/// lever, a no-op for any job with no suite in flight.
/// An error is a failed enumeration (no suite was signalled) or a failed
/// retirement of the issue's compile holds.
pub(crate) async fn cancel_turn_end_checks_for_issue(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
) -> Result<(), String> {
    let issue_id_owned = issue_id.to_string();
    let job_ids = db
        .read(|conn| {
            let issue_id = issue_id_owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id FROM jobs WHERE issue_id = ?1",
                        (issue_id.as_str(),),
                    )
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await? {
                    ids.push(row.text(0)?);
                }
                Ok(ids)
            })
        })
        .await;
    let signalled = match job_ids {
        Ok(ids) => {
            for job_id in &ids {
                orch.cancel_turn_end_checks(job_id, TurnEndCancelReason::IssueResolved);
            }
            log::debug!(
                "cancel_turn_end_checks_for_issue({}): signalled {} job(s)",
                short_id(issue_id),
                ids.len()
            );
            Ok(())
        }
        Err(e) => {
            log::warn!(
                "cancel_turn_end_checks_for_issue({}): failed to enumerate jobs: {}",
                short_id(issue_id),
                e
            );
            Err(format!("turn-end checks were not signalled: {e}"))
        }
    };
    let retired = crate::execution::checks_base_compile::store::retire_issue(
        db,
        issue_id,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map(|_| ())
    .map_err(|error| {
        log::warn!("could not retire compile holds for issue {issue_id}: {error}");
        format!("compile holds were not retired: {error}")
    });
    signalled.and(retired)
}

/// Whether a turn-end (`when:review`) wave may still be launched for a job.
///
/// One decision, taken from the owning database and the live fleet, asked at
/// both moments that matter: before the detached suite is spawned at all, and
/// again immediately before any cell request is submitted. Two calls because the
/// window between them is minutes wide (branch resolution, changed-file diffs,
/// input planning, tree hashing), and an issue that merges inside it has already
/// made the wave pointless. Discovering that only after taking admission has
/// already spent the machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WaveLaunchability {
    /// Launch: the issue is live and the job is not cancelled.
    ///
    /// The job's own cell residency is deliberately not consulted. A wave is a
    /// `PureVerdict` batch built from the SEALED commit and published as a
    /// temporary ref, so it never runs in the owner's workspace, and an owner
    /// whose cell is awaiting reclaim is exactly the dormant PR owner whose
    /// verdicts the review gate is waiting on.
    Ready,
    /// Launch nothing and record nothing. A wave withdrawn here never asked for
    /// capacity, so there is no verdict to explain and no red infrastructure
    /// check to explain it with.
    Withdrawn(WaveWithdrawal),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WaveWithdrawal {
    /// The issue reached a terminal state: nobody will review this tree again.
    IssueResolved(String),
    /// The job's own work was cancelled.
    JobCancelled,
    /// The job's coordinates no longer resolve at all.
    JobUnknown,
}

impl WaveWithdrawal {
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::IssueResolved(status) => format!("its issue is already {status}"),
            Self::JobCancelled => "the job was cancelled".to_string(),
            Self::JobUnknown => "the job no longer resolves".to_string(),
        }
    }
}

/// Ask whether a turn-end wave for `job_id` may launch right now.
///
/// Fails OPEN on every fault it meets. This guard exists to stop work nobody
/// wants, not to become one more way a review gate disappears on a shipping
/// branch: an unreadable database says nothing about whether the issue resolved,
/// and treating it as a withdrawal would silently drop the wave.
pub(crate) async fn turn_end_launchability(orch: &Orchestrator, job_id: &str) -> WaveLaunchability {
    let db = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        Ok(db) => db,
        Err(error) => {
            log::warn!(
                "turn-end launchability for job {}: owning database unresolved ({error}); \
                 treating the wave as launchable",
                short_id(job_id)
            );
            return WaveLaunchability::Ready;
        }
    };
    // Both statuses come from ONE read, so the answer describes a single instant
    // rather than two that a resolution could land between.
    let owned_job_id = job_id.to_string();
    let statuses = db
        .read(|conn| {
            let job_id = owned_job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT i.status, j.status
                         FROM jobs j JOIN issues i ON i.id = j.issue_id
                         WHERE j.id = ?1 LIMIT 1",
                        (job_id.as_str(),),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.text(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await;
    match statuses {
        Ok(Some((issue_status, job_status))) => {
            if matches!(issue_status.as_str(), "merged" | "closed" | "done") {
                return WaveLaunchability::Withdrawn(WaveWithdrawal::IssueResolved(issue_status));
            }
            if job_status == "cancelled" {
                return WaveLaunchability::Withdrawn(WaveWithdrawal::JobCancelled);
            }
        }
        // A job row that is not there is not a job whose tree anyone reviews. A
        // project-level job has no issue and never arms this cadence.
        Ok(None) => return WaveLaunchability::Withdrawn(WaveWithdrawal::JobUnknown),
        Err(error) => {
            log::warn!(
                "turn-end launchability for job {}: status read failed ({error}); \
                 treating the wave as launchable",
                short_id(job_id)
            );
            return WaveLaunchability::Ready;
        }
    }
    WaveLaunchability::Ready
}

/// The issue a job belongs to, or `None` for a project-level job.
async fn issue_id_for_job(db: &LocalDb, job_id: &str) -> Option<String> {
    db.read(|conn| {
        let job_id = job_id.to_string();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT issue_id FROM jobs WHERE id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
            cairn_core_base::storage::next_opt_text(&mut rows, 0).await
        })
    })
    .await
    .ok()
    .flatten()
}

/// How often a deferred wave re-asks whether its node has gone quiet.
const WAVE_SETTLE_POLL_MS: u64 = 3_000;

/// The longest a job's review gate defers to its node's own work before a wave
/// proceeds to request fleet capacity. Capacity and cell waits are separate.
///
/// Deferral must never become suppression. Yielding is safe because a node that
/// is working reaches another turn-end, which arms another wave — but the review
/// gate may not be made to DEPEND on that. Evidence of "busy" that never clears
/// (a node that submits without pause, a cell whose advertised occupancy outlives
/// the command in it) has to end in a wave that runs rather than one that waited
/// forever. This is a bound on WAITING, never on running: nothing is killed when
/// it elapses, a wave is released.
///
/// Measured per job across waves, not per wave ([`ReviewDeferrals`]).
///
/// Long enough to sit out a full `rust-tests` a builder started itself, and no
/// longer.
const WAVE_SETTLE_CEILING_MS: u64 = 10 * 60 * 1_000;

/// When each job's review gate began yielding to its node, carried across the
/// waves that yield.
///
/// The settle ceiling bounds how long a JOB yields to node work before a wave
/// requests fleet capacity, not how old one wave is. A wave deferring to a busy node is
/// withdrawn when the node's branch advances, and its successor plans the new
/// head. Were the clock the wave's own, a node that is always busy and whose
/// branch moves more often than the ceiling (its own commits, its tasks'
/// commits, patch-changing base replays) would restart it on every advance and
/// never be reviewed at all. So the start of the wait is kept here, keyed by
/// job: the first wave to defer opens it, a wave withdrawn because its branch
/// advanced leaves it open for its successor, and a wave that clears the settle
/// loop, or finds nothing owed, closes it.
///
/// Runtime-only: a restart starts the clock again, which costs at most one more
/// ceiling.
#[derive(Default)]
pub(crate) struct ReviewDeferrals {
    since: std::sync::Mutex<std::collections::HashMap<String, tokio::time::Instant>>,
}

impl ReviewDeferrals {
    /// Open the job's deferral now, or keep the one an earlier wave opened.
    /// Returns how long it has been open.
    fn open(&self, job_id: &str) -> std::time::Duration {
        let mut since = self
            .since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        since
            .entry(job_id.to_string())
            .or_insert_with(tokio::time::Instant::now)
            .elapsed()
    }

    /// The job's review gate is no longer deferred: a wave cleared settling, or
    /// the job's head turned out to owe no review.
    pub(crate) fn close(&self, job_id: &str) {
        self.since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(job_id);
    }

    /// Elapsed node-work deferral debt, including gaps between waves, or `None`
    /// when no debt remains. This alone does not prove a polling wave exists.
    pub(crate) fn unreviewed_for(&self, job_id: &str) -> Option<std::time::Duration> {
        self.since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(job_id)
            .map(tokio::time::Instant::elapsed)
    }
}

/// One node's own work, as the fleet currently reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NodeWorkInFlight {
    /// How many fleet requests the node's jobs hold right now. Zero represents
    /// a live or self-suspended head turn instead of a fleet request.
    requests: usize,
    /// One representative command, so the record a reader sees names what the
    /// wave yielded to rather than only that it yielded.
    command: String,
}

impl NodeWorkInFlight {
    fn describe(&self) -> String {
        match self.requests {
            0 => self.command.clone(),
            1 => format!("its own `{}`", self.command),
            n => format!("{n} commands of its own, including `{}`", self.command),
        }
    }
}

/// What `jobs` is running on the fleet right now, or `None` when they hold
/// nothing.
///
/// Reads exactly what the Running list reads — the cells' current occupancy and
/// the queue behind them — so the work a wave says it is yielding to is the work
/// an operator can watch it yield to. A queued request counts: it holds a place
/// in an admission queue and is about to become a running command.
///
/// Ownership is read from either the requesting job or the owner reference,
/// because different submitters populate different ones and a wave that missed
/// half the node's work would defer to nothing.
fn node_work_in_flight(
    snapshot: &cairn_common::executor_protocol::FleetSnapshot,
    jobs: &BTreeSet<String>,
) -> Option<NodeWorkInFlight> {
    if jobs.is_empty() {
        return None;
    }
    let owned = |requesting: Option<&str>,
                 owner: Option<&cairn_common::executor_protocol::CellOwnerRef>| {
        requesting.is_some_and(|job| jobs.contains(job))
            || owner
                .and_then(|owner| owner.job_id.as_deref())
                .is_some_and(|job| jobs.contains(job))
    };
    let running = snapshot
        .cells
        .iter()
        .filter_map(|cell| cell.occupancy.command.as_ref())
        .filter(|active| owned(active.requesting_job_id.as_deref(), active.owner.as_ref()))
        .map(|active| active.command.as_str());
    let queued = snapshot
        .queued_requests
        .iter()
        .filter(|queued| owned(queued.requesting_job_id.as_deref(), queued.owner.as_ref()))
        .map(|queued| queued.command.as_str());
    let mut commands: Vec<&str> = running.chain(queued).collect();
    if commands.is_empty() {
        return None;
    }
    commands.sort_unstable();
    Some(NodeWorkInFlight {
        requests: commands.len(),
        command: summarize_command(commands[0]),
    })
}

/// A command as a log line wants it: the first non-empty line, bounded.
fn summarize_command(command: &str) -> String {
    const MAX: usize = 60;
    let first = command
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or(command)
        .trim();
    match first.char_indices().nth(MAX) {
        Some((cut, _)) => format!("{}\u{2026}", &first[..cut]),
        None => first.to_string(),
    }
}

/// The environment overrides the turn-end engine evaluates its cache phase
/// under. Named once so the reuse re-check above submission and the engine's own
/// lookup below it cannot drift apart into two different verdict identities.
const TURN_END_EFFECTIVE_ENV: &[(String, String)] = &[];

/// The indices of `lanes` that still have to run.
///
/// Indices rather than a filtered list, because batch items and the check engine
/// both address a lane by its position in the ORIGINAL plan set: a lane answered
/// from cache has to keep its place so outcomes reassemble in plan order.
fn lanes_to_submit(
    lanes: &[(CheckPlan, String)],
    covered: impl Fn(&CheckPlan, &str) -> bool,
) -> Vec<usize> {
    lanes
        .iter()
        .enumerate()
        .filter(|(_, (plan, input_hash))| !covered(plan, input_hash))
        .map(|(index, _)| index)
        .collect()
}

/// Whether a wave may take admission now, keep waiting, or has waited long
/// enough that it must run regardless.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettleDecision {
    Proceed,
    Wait,
    ProceedUnsettled,
}

fn settle_decision(busy: bool, waited_ms: u64) -> SettleDecision {
    if !busy {
        return SettleDecision::Proceed;
    }
    if waited_ms >= WAVE_SETTLE_CEILING_MS {
        SettleDecision::ProceedUnsettled
    } else {
        SettleDecision::Wait
    }
}

/// How a wave's deferral ended.
///
/// Two outcomes rather than four, because the caller has exactly one decision to
/// take from this. Which of the three proceeding paths it was — never waited,
/// waited and the node settled, waited out the ceiling — is recorded on the
/// attempt row and logged at the moment it happens, where the reason is still in
/// hand; re-deriving it here would only let the two accounts drift.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WaveSettle {
    /// Take admission.
    Proceed,
    /// The wave was withdrawn while waiting, having asked for no machine at all.
    Cancelled {
        waited_ms: u64,
        reason: TurnEndCancelReason,
    },
}

/// Wait for the node this wave checks to stop running work of its own.
///
/// Scoped to every job sharing the node's branch — the same scope the
/// branch-advance withdrawal uses, so the two agree about whose work is whose.
/// A sibling's wave counts as work too, and that is the point: the second wave
/// waits, and by the time it proceeds the first one's verdicts are in the cache
/// answering it, instead of both compiling the same tree at once.
pub(crate) async fn defer_until_node_settles(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    cancel: &TurnEndCancel,
) -> WaveSettle {
    settle_wave(
        &orch.review_deferrals,
        job_id,
        cancel,
        move || async move {
            // Branch membership is re-resolved on every pass rather than fixed
            // at entry. A wait can last minutes, and the node spawning a
            // sub-agent task during one is precisely a node that is still
            // working: a membership set frozen before the wait would see that
            // task's cell as somebody else's and call the node quiet the moment
            // the original command cleared.
            let mut jobs: BTreeSet<String> =
                crate::execution::checks::jobs_sharing_branch(&orch.db.local, job_id)
                    .await
                    .into_iter()
                    .collect();
            jobs.insert(job_id.to_string());
            if let Some(work) = node_work_in_flight(&orch.fleet.snapshot(), &jobs) {
                return Some(work);
            }
            crate::messages::delivery::head_turn_for_job_async(orch, job_id)
                .await
                .mid_work_reason()
                .map(|reason| NodeWorkInFlight {
                    requests: 0,
                    command: reason.to_string(),
                })
        },
        |state, reason| record_settle(orch, job_id, attempt_id, state, reason),
    )
    .await
}

/// The deferral itself, over whatever reports the node's work: the fleet in
/// production, a script in tests.
///
/// The ceiling is read from the job's [`ReviewDeferrals`] entry rather than from
/// when this wave began waiting, so a wave inherits the wait of the waves its
/// branch's advances withdrew before it.
async fn settle_wave<W, F>(
    deferrals: &ReviewDeferrals,
    job_id: &str,
    cancel: &TurnEndCancel,
    mut node_work: W,
    mut record: impl FnMut(&str, &str),
) -> WaveSettle
where
    W: FnMut() -> F,
    F: std::future::Future<Output = Option<NodeWorkInFlight>>,
{
    let started = tokio::time::Instant::now();
    let mut deferred = false;
    let withdrawn = |reason: TurnEndCancelReason| {
        // Only staleness owes a successor (`TurnEndSlot::release`), and only a
        // successor can inherit the wait. Any other cause ends the job's
        // obligation to review this head, so it ends the deferral too.
        if reason != TurnEndCancelReason::BranchAdvanced {
            deferrals.close(job_id);
        }
        WaveSettle::Cancelled {
            waited_ms: started.elapsed().as_millis() as u64,
            reason,
        }
    };
    loop {
        // A wave already told its head is stale is never admitted on that head,
        // even past the ceiling: its successor plans the newest head and takes
        // admission there, inheriting this wait.
        if let Some(reason) = cancel.cancel_reason() {
            return withdrawn(reason);
        }
        let work = node_work().await;
        let unreviewed_ms = match work {
            Some(_) => deferrals.open(job_id),
            None => deferrals.unreviewed_for(job_id).unwrap_or_default(),
        }
        .as_millis() as u64;
        match settle_decision(work.is_some(), unreviewed_ms) {
            SettleDecision::Proceed => {
                deferrals.close(job_id);
                if deferred {
                    let reason = format!(
                        "the node settled after {}s; releasing node-work deferral before fleet admission",
                        started.elapsed().as_secs()
                    );
                    record("runtime_started", &reason);
                    log::info!("turn-end checks for job {}: {reason}", short_id(job_id));
                }
                return WaveSettle::Proceed;
            }
            SettleDecision::ProceedUnsettled => {
                deferrals.close(job_id);
                let work = work.map(|work| work.describe()).unwrap_or_default();
                let reason = format!(
                    "the node remains busy ({work}), and its review has deferred node work for \
                     {}s; releasing node-work deferral to request fleet capacity rather than \
                     letting a deferral become a dropped review gate",
                    unreviewed_ms / 1_000
                );
                record("runtime_started", &reason);
                log::warn!("turn-end checks for job {}: {reason}", short_id(job_id));
                return WaveSettle::Proceed;
            }
            SettleDecision::Wait => {
                if !deferred {
                    let work = work.map(|work| work.describe()).unwrap_or_default();
                    let reason = format!(
                        "deferring: the node remains busy ({work}), which has right of way over its \
                         own review wave; node-work deferral has lasted {}s, and the wave \
                         leaves node-work deferral at {}s (fleet capacity and cells may still wait)",
                        unreviewed_ms / 1_000,
                        WAVE_SETTLE_CEILING_MS / 1_000
                    );
                    record("deferred", &reason);
                    log::info!("turn-end checks for job {}: {reason}", short_id(job_id));
                    deferred = true;
                }
                tokio::select! {
                    biased;
                    reason = cancel.cancelled() => return withdrawn(reason),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(WAVE_SETTLE_POLL_MS)) => {}
                }
            }
        }
    }
}

/// Persist one step of the deferral onto the attempt row. Best-effort: a wave
/// that cannot record why it waited still runs, because the verdict is the
/// obligation and the record is the explanation.
fn record_settle(orch: &Orchestrator, job_id: &str, attempt_id: &str, state: &str, reason: &str) {
    if let Err(error) = transition_turn_end_attempt(orch, job_id, attempt_id, state, Some(reason)) {
        log::warn!(
            "turn-end checks for job {}: could not record the {state} step ({error})",
            short_id(job_id)
        );
    }
}

/// The ordinary wave, plus the launch of any `pinBump` lanes the change owes
/// into `pin_bump_lanes`. Those run in a task of their own beside this wave's
/// batch, and the caller waits for them after this returns.
async fn run_turn_end_checks_inner(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    cancel: &TurnEndCancel,
    pin_bump_lanes: &mut Option<PinBumpLanesTask>,
) -> Result<TurnEndDisposition, String> {
    // 1. Resolve the node's durable branch coordinate and base anchors.
    let owning_db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(coords) = resolve_job_coords(&owning_db, job_id).await? else {
        return Ok(TurnEndDisposition::Skipped(
            "job coordinates are unavailable",
        ));
    };
    // Nothing that follows is owed if this wave may not launch: its verdicts
    // would validate a tree nobody will review again. Asked again immediately
    // before submission, because
    // everything between here and there takes minutes. The mid-flight case (a
    // resolution landing WHILE a check runs) is the `cancel` race around the
    // suite below (CAIRN-2648).
    if let WaveLaunchability::Withdrawn(withdrawal) = turn_end_launchability(orch, job_id).await {
        log::info!(
            "turn-end checks for job {}: {}; nothing to run",
            short_id(job_id),
            withdrawal.describe()
        );
        return Ok(TurnEndDisposition::Withdrawn(withdrawal.describe()));
    }
    let repo_root = PathBuf::from(&coords.repository_path);
    let logical_repository = {
        let jj_binary_path = orch.jj_binary_path.clone();
        let config_dir = orch.config_dir.clone();
        let project_repo = repo_root.clone();
        tokio::task::spawn_blocking(move || {
            let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
        })
        .await
        .map_err(|error| format!("turn-end coordinate repository task failed: {error}"))??
    };
    let store_dir = logical_repository.clone();
    // Capture the wave's coordinate exactly once: prepare the node's own branch
    // against its declared integration target and judge the prepared head. The
    // base the prepared head contains is then both the node's fork point and the
    // target tip this wave reads, so nothing below resolves a moving name, and
    // a base that moves after this point does not change what the wave is
    // about. The recorded `jobs.base_commit` row is never consulted: it is the
    // coordinate the branch was cut at and does not follow a base advance
    // (CAIRN-3108).
    let capture = match capture_review_head(
        orch,
        &owning_db,
        job_id,
        &coords,
        logical_repository.clone(),
    )
    .await
    {
        Ok(capture) => capture,
        Err(refusal) => {
            log::info!(
                "turn-end checks for job {}: nothing to run: {refusal}",
                short_id(job_id)
            );
            if let Some(reason) = refusal.merge_queue_deferral() {
                return Ok(TurnEndDisposition::Unprepared(reason.to_string()));
            }
            return Ok(if let Some(conflict) = refusal.base_conflict() {
                record_wave_conflict(&owning_db, job_id, attempt_id, &WaveConflict::of(conflict))
                    .await;
                TurnEndDisposition::ConflictsWithBase(format!(
                    "{refusal} Once this node has handed off, its reviewers are told the same \
                     through the handoff."
                ))
            } else {
                TurnEndDisposition::Unprepared(refusal.to_string())
            });
        }
    };
    let prepared = capture
        .prepared
        .clone()
        .expect("a review wave captures its node's managed branch");
    log::info!(
        "turn-end checks for job {}: {}",
        short_id(job_id),
        capture.provenance()
    );
    if let Some(declined) = &prepared.declined_carry {
        if let Err(error) = record_declined_carry(
            &owning_db,
            job_id,
            attempt_id,
            &prepared.base_branch,
            &declined.onto_base,
            &prepared.head_after,
        )
        .await
        {
            log::warn!(
                "turn-end checks for job {}: the declined carry was not recorded ({error})",
                short_id(job_id)
            );
        }
    }
    let sealed_commit = capture.commit_id.clone();
    let base = prepared.base_commit.clone();
    let target_head = prepared.base_commit.clone();

    // Resolve the selected source once. Workspace definition and preparation
    // remain pinned to this snapshot even while the wave yields to node work;
    // InTree continues to read the evaluated commit's own definition.
    let (
        checks,
        extra_inputs,
        unsupported,
        budgets,
        governing_revision,
        workspace_policy,
        sealed_workspace_check,
    ) = match load_checks_contract_at_commit_detailed(
        &owning_db,
        &orch.config_dir,
        &coords.project_id,
        &repo_root,
        &sealed_commit,
    )
    .await
    {
        Ok(loaded) => {
            let sealed_workspace_check = loaded.workspace_check_config();
            (
                loaded.contract.checks,
                loaded.contract.extra_inputs,
                loaded.contract.unsupported,
                loaded.contract.budgets,
                loaded.governing_revision,
                loaded.workspace_policy,
                sealed_workspace_check,
            )
        }
        Err(
            crate::execution::checks::CommitChecksContractError::Missing
            | crate::execution::checks::CommitChecksContractError::NoChecks
            | crate::execution::checks::CommitChecksContractError::Untrusted(_),
        ) => {
            log::debug!(
                "turn-end checks for job {}: commit {} declares no checks; nothing to run",
                short_id(job_id),
                sealed_commit
            );
            return Ok(TurnEndDisposition::Skipped(
                "selected configuration declares no review checks",
            ));
        }
        Err(error) => return Err(error.manual_diagnostic(&sealed_commit)),
    };
    if let cairn_config::project_source::ConfigRevision::InTreeCommit(commit) = &governing_revision
    {
        assert_eq!(
            commit, &sealed_commit,
            "InTree review checks must evaluate their defining commit"
        );
    }

    // 3. Resolve the DB that owns this job (used below to queue the results push).
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;

    // 4. Compute changed files between immutable logical coordinates.
    let wave_base = base.clone();
    let key_base = base.clone();
    // Every read below is addressed by the captured head and base alone, so it
    // runs pinned to an operation indexing them and can never settle a split
    // operation log the way a store loaded at its head would.
    let jj = match crate::execution::checks::immutable_read_jj(
        &cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        &logical_repository,
        &[sealed_commit.as_str(), base.as_str()],
    ) {
        Ok(jj) => jj,
        Err(error) => {
            log::warn!(
                "turn-end checks for job {}: nothing to run: {error}",
                short_id(job_id)
            );
            return Ok(TurnEndDisposition::Unprepared(error));
        }
    };
    let changed_jj = jj.clone();
    let changed_repo = logical_repository.clone();
    let changed_head = sealed_commit.clone();
    let changed = match tokio::task::spawn_blocking(move || {
        logical_changed_files(&changed_jj, &changed_repo, &base, &changed_head)
    })
    .await
    .map_err(|error| format!("turn-end changed-file task failed: {error}"))?
    {
        Ok(changed) => changed,
        Err(error) => {
            log::warn!(
                "turn-end checks for job {}: changed-file set unresolvable; nothing to run: {error}",
                short_id(job_id)
            );
            return Ok(TurnEndDisposition::Skipped(
                "changed-file set is unresolvable",
            ));
        }
    };
    if changed.is_empty() && workspace_policy.is_none() {
        log::debug!(
            "turn-end checks for job {}: empty changed-file set; nothing to run",
            short_id(job_id)
        );
        return Ok(TurnEndDisposition::Skipped("changed-file set is empty"));
    }

    // 4b. The `pinBump` gate's lanes. A head that changes a pin the target's
    // `pinBumps` declares will face a gate that needs each of that spec's
    // checks verified on each of its platforms, and this wave's own batch runs
    // on one machine. So each lane is requested here, on its own platform,
    // through the producer `cairn check run --os` uses. The spec is read at the
    // target's tip, as the gate reads it, so a branch cannot choose its lanes.
    let config_jj = jj.clone();
    let config_repository = logical_repository.clone();
    let config_tip = target_head.clone();
    let config_context = crate::config::project_source_context::ProjectSourceContext::load_in(
        &owning_db,
        &orch.config_dir,
        &coords.project_id,
    )
    .await?;
    let owed = tokio::task::spawn_blocking(move || {
        resolve(
            &config_context.source(),
            Revision::At {
                commit: &config_tip,
                reader: &JjStoreTree {
                    jj: &config_jj,
                    store: &config_repository,
                },
            },
        )
        .map_err(|error| error.to_string())
        .and_then(|resolved| {
            resolved
                .bytes
                .map(String::from_utf8)
                .transpose()
                .map_err(|error| error.to_string())
        })
    })
    .await
    .map_err(|error| format!("the target config task failed: {error}"))
    .and_then(|read| read)
    .and_then(|text| pin_bump_lanes_owed(text.as_deref(), &changed));
    match owed {
        Ok(lanes) if lanes.is_empty() => {}
        Ok(lanes) => {
            *pin_bump_lanes = Some(launch_pin_bump_lanes(
                orch,
                owning_db.clone(),
                job_id,
                &coords,
                &sealed_commit,
                &target_head,
                capture.clone(),
                lanes,
            ));
        }
        Err(error) => log::warn!(
            "turn-end checks for job {}: the target's pinBumps at {target_head} are unreadable, so this wave requests no pinBump lanes: {error}",
            short_id(job_id)
        ),
    }

    // 5. Select the applicable turn-end checks (cadence + input gate). Resolving
    // each check's inputs reads the sealed tree, and target expansion may run
    // cargo metadata, so planning belongs on the blocking pool.
    let planning_policy = workspace_policy.clone();
    let planning_revision = governing_revision.clone();
    let planning_checks = checks.clone();
    let planning_extra_inputs = extra_inputs.clone();
    let planning_changed = changed.clone();
    let planning_repo = repo_root.clone();
    let planning_jj = jj.clone();
    let planning_repository = logical_repository.clone();
    let planning_commit = sealed_commit.clone();
    let planning_db = orch.db.local.clone();
    let planning_project = coords.project_id.clone();
    let planning_base_label = prepared.base_branch.clone();
    let (
        plans,
        applicable_names,
        (input_hashes, whole_suite_hashes),
        tree_hash,
        expected_toolchain,
        base_findings,
        compile_proofs,
    ) = tokio::task::spawn_blocking(move || {
        // The entry listing feeds both the derived closures and the per-check
        // cache key below, so it is read once here.
        let entries = if planning_policy.is_some()
            || any_check_declares_inputs(planning_checks.values())
            || planning_checks
                .values()
                .any(|check| crate::execution::selection::can_prove_rust_compile(&check.command))
        {
            tree_entries(&planning_jj, &planning_repository, &planning_commit).ok()
        } else {
            None
        };
        let blobs = TreeBlobs {
            jj: &planning_jj,
            repository: &planning_repository,
        };
        let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
        if planning_policy.is_some() {
            if let Some(name) = planning_checks.keys().next() {
                crate::execution::inputs::workspace_runner_support(&snapshot)
                    .map_err(|error| format!("Workspace review check {name:?}: {error}"))?;
            }
        }
        let inputs = ResolvedInputs::resolve(&planning_checks, &planning_extra_inputs, &snapshot);
        // Every check is planned once. The wave runs the turn-end share,
        // and records which checks of every cadence apply: `/checks` reads
        // a lane missing from that record as excluded by its impact, so a
        // write lane the review cadence never runs must still be listed.
        let expected_toolchain = crate::execution::check_identity::expected_planning_toolchain(
            &planning_checks,
            &planning_repo,
        );
        let mut every = plan_checks(
            &planning_checks,
            &inputs,
            &planning_changed,
            &expected_toolchain,
        );
        if planning_policy.is_some() {
            crate::execution::selection::consider_workspace_inputs(&mut every);
        }
        let applicable_names = every
            .iter()
            .filter(|plan| plan.applies)
            .map(|plan| plan.name.clone())
            .collect::<std::collections::HashSet<_>>();
        let mut plans = turn_end_plans(every, &planning_checks);
        if let Some(policy) = planning_policy.as_ref() {
            for plan in &mut plans {
                plan.workspace_inputs_reusable =
                    crate::execution::check_identity::workspace_inputs_reusable(policy);
            }
        }
        let compile_proofs = crate::execution::checks_base_compile::review_compile_proofs(
            &plans,
            &planning_checks,
            &inputs,
            &planning_changed,
            &snapshot,
        );
        if plans.is_empty() {
            return Ok((
                plans,
                applicable_names,
                (
                    std::collections::HashMap::new(),
                    std::collections::HashMap::new(),
                ),
                String::new(),
                String::new(),
                None,
                compile_proofs,
            ));
        }
        // 6. The immutable tree identity, and every configured check's input
        // hash at it: the key this wave reuses and records under, and the key
        // the `/checks` projection reads lanes by while the wave runs.
        let tree_hash = logical_tree_hash(&planning_jj, &planning_repository, &planning_commit)
            .map_err(|error| error.to_string())?;
        let base_entries = crate::execution::checks::key_base_entries(
            &planning_checks,
            &planning_jj,
            &planning_repository,
            &key_base,
            &planning_commit,
            &planning_changed,
        );
        // The base finding set the lint lane ships (step 11), read once
        // here because its key names it.
        let base_findings = crate::execution::lint_baseline::lint_baseline_for(
            &crate::execution::lint_baseline::LintBaselineSource {
                governing: &crate::execution::lint_baseline::BaselineGoverning::sealed(
                    &planning_revision,
                    &planning_checks,
                    &planning_extra_inputs,
                    planning_policy.as_ref(),
                ),
                jj: &planning_jj,
                object_repository: &planning_repo,
                repository: &planning_repository,
                base: &key_base,
                head: &planning_commit,
                base_label: Some(&planning_base_label),
            },
            planning_db,
            &planning_project,
            planning_checks.keys().map(String::as_str),
        );
        let basis = crate::execution::checks::ChangeBasis::Against {
            changed: &planning_changed,
            base_entries: base_entries.as_deref(),
            base_findings: base_findings.as_ref(),
        };
        let mut input_hashes = check_input_hashes(
            &planning_checks,
            &inputs,
            entries.as_deref(),
            &tree_hash,
            basis,
        );
        let mut whole_suite_hashes = crate::execution::checks::whole_suite_input_hashes(
            &planning_checks,
            &inputs,
            entries.as_deref(),
            &tree_hash,
            basis,
        );
        if let Some(policy) = planning_policy.as_ref() {
            for (name, hash) in input_hashes.iter_mut().chain(whole_suite_hashes.iter_mut()) {
                *hash = crate::execution::check_identity::workspace_input_hash(
                    hash,
                    &planning_checks[name],
                    policy,
                    &planning_extra_inputs,
                );
            }
        }
        Ok::<_, String>((
            plans,
            applicable_names,
            (input_hashes, whole_suite_hashes),
            tree_hash,
            expected_toolchain,
            base_findings,
            compile_proofs,
        ))
    })
    .await
    .map_err(|error| format!("turn-end check planning task failed: {error}"))??;
    if plans.is_empty() {
        log::debug!(
            "turn-end checks for job {}: no applicable review check; nothing to run",
            short_id(job_id)
        );
        return Ok(TurnEndDisposition::Skipped(
            "no review check applies to the changed files",
        ));
    }

    let canonical_repo = coords.repository_path.clone();

    // Is this node's sealed tree byte-identical to the tree of the exact base
    // commit it was prepared onto? Compared as trees, so the answer is a fact
    // about content rather than bookkeeping. Unreadable leaves this false, which
    // runs the suite.
    let tree_matches_base = {
        let (base_jj, base_repo, base_commit) = (
            jj.clone(),
            logical_repository.clone(),
            prepared.base_commit.clone(),
        );
        tokio::task::spawn_blocking(move || logical_tree_hash(&base_jj, &base_repo, &base_commit))
            .await
            .ok()
            .and_then(Result::ok)
            .is_some_and(|base_tree| base_tree == tree_hash)
    };

    // Publish the immutable facts this wave planned with: on its attempt row
    // for good, and in memory for the 1 Hz status poll. The in-memory copy stays
    // valid until the single-flight slot is released because this suite is
    // pinned to the sealed tree.
    let plan = std::sync::Arc::new(WavePlan {
        head: sealed_commit.clone(),
        governing_revision: Some(governing_revision.clone()),
        base: wave_base,
        tree_hash: tree_hash.clone(),
        checks: checks.clone(),
        applicable_names,
        input_hashes: input_hashes.clone(),
        whole_suite_hashes,
        expected_toolchain,
        unsupported,
        capture: Some(crate::execution::checks::CheckCapture::of(&capture)),
        changed_paths: Some(changed.iter().map(|change| change.path.clone()).collect()),
        base_lint: base_findings
            .as_ref()
            .map(crate::execution::lint_baseline::reader_base_keys),
    });
    record_wave_plan(&owning_db, job_id, attempt_id, &plan).await;
    cancel.set_runtime_status(attempt_id, plan);

    // 7. Loop-break gate: drop any plan whose INPUT hash (the content of just
    // that check's impact-matched files) is infrastructure-suppressed; every
    // other plan goes on to the reuse re-check and the engine. A lane the engine
    // answers from reuse records only a commit alias, and it stays visible on
    // `/checks` because that projection reads lanes by this same input hash.
    let db = orch.db.local.clone();
    let cache_db = db.clone();
    let cache_checks = checks.clone();
    let cache_input_hashes = input_hashes;
    let cache_tree_hash = tree_hash.clone();
    let cache_project_id = coords.project_id.clone();
    let cache_job_id = job_id.to_string();
    let cache_commit = sealed_commit.clone();
    // The fleet is not reachable inside the blocking task, so the scope set this
    // cadence reads suppression against is resolved out here, once, keyed by
    // check name because each check asks its own placement question.
    let cache_infra_scopes: std::collections::HashMap<
        String,
        crate::execution::cache::InfraScopes,
    > = plans
        .iter()
        .map(|plan| plan.name.clone())
        .zip(
            review_infra_scopes(
                orch,
                &cache_project_id,
                &cache_job_id,
                &cache_commit,
                &coords.repository_path,
                workspace_policy.as_ref(),
                &plans
                    .iter()
                    .map(|plan| review_check_placement_question(cache_checks.get(&plan.name)))
                    .collect::<Vec<_>>(),
            )
            .await,
        )
        .collect();
    let unknown_pins: std::collections::HashSet<String> = plans
        .iter()
        .filter(|plan| review_executor_pin_warning(orch, cache_checks.get(&plan.name)).is_some())
        .map(|plan| plan.name.clone())
        .collect();
    // A name refusal is not a candidate for an admission compile hold.
    let compile_gate = crate::execution::checks_base_compile::ReviewCompileGate {
        db: owning_db.clone(),
        project: coords.project_id.clone(),
        project_key: coords.project_key.clone(),
        jj: jj.clone(),
        repository: logical_repository.clone(),
        head: sealed_commit.clone(),
        proofs: compile_proofs,
    };
    let mut early_gate = compile_gate.clone();
    early_gate
        .proofs
        .retain(|name, _| !unknown_pins.contains(name));
    let early_holds = early_gate.refresh().await;
    let (held_plans, plans): (Vec<_>, Vec<_>) = plans
        .into_iter()
        .partition(|plan| early_holds.contains_key(&plan.name));
    let cache_unplaceable: std::collections::HashSet<String> = plans
        .iter()
        .filter(|plan| {
            let check = cache_checks.get(&plan.name);
            unknown_pins.contains(&plan.name)
                || orch
                    .fleet
                    .unplaceable_reason(
                        check.and_then(|check| check.executor.as_ref()),
                        &check
                            .map(crate::execution::check_identity::verdict_platforms)
                            .unwrap_or_default(),
                    )
                    .is_some()
        })
        .map(|plan| plan.name.clone())
        .collect();
    let same_base_tree = tree_matches_base && held_plans.is_empty();
    let cache_revision = governing_revision.clone();
    let cache_filtered = tokio::task::spawn_blocking(move || {
        let refresh_pins = pending_executor_pin_refreshes(
            &cache_db,
            &cache_project_id,
            &cache_checks,
            crate::execution::cache::HeadVerdictKeys {
                tree_hash: &cache_tree_hash,
                input_hashes: &cache_input_hashes,
                job_id: &cache_job_id,
                commit_sha: &cache_commit,
                base_commit: None,
                base_lint: None,
                earlier_builds: &[],
                governing_revision: &cache_revision,
                expected_toolchain: "",
            },
        );
        let mut cache_unplaceable = cache_unplaceable;
        cache_unplaceable.extend(refresh_pins.iter().cloned());
        let (mut runnable, suppressed) = hold_back_suppressed(
            &cache_db,
            &cache_project_id,
            &cache_tree_hash,
            &cache_job_id,
            &cache_commit,
            plans,
            &cache_input_hashes,
            &cache_infra_scopes,
            &cache_unplaceable,
        );
        runnable.extend(held_plans.into_iter().map(|plan| {
            let input_hash = cache_input_hashes[&plan.name].clone();
            (plan, input_hash)
        }));
        (runnable, suppressed, refresh_pins)
    })
    .await
    .map_err(|error| format!("turn-end cache planning task failed: {error}"))?;
    let (cache_filtered, suppressed, refresh_pins) = cache_filtered;
    if !suppressed.is_empty() {
        log::warn!(
            "turn-end checks for job {}: running none of [{}] \u{2014} infrastructure-suppressed \
             after {} consecutive infrastructure failures",
            short_id(job_id),
            suppressed.join(", "),
            crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND
        );
    }
    let mut to_run = match turn_end_launch(
        cache_filtered,
        same_base_tree,
        workspace_policy.is_some(),
    ) {
        TurnEndLaunch::Launch(plans) => plans,
        TurnEndLaunch::Skip(TurnEndSkip::FullyCached) => {
            log::debug!(
                "turn-end checks for job {}: every applicable check is already cached for this tree; nothing to run",
                short_id(job_id)
            );
            return Ok(TurnEndDisposition::CacheCovered(
                "every applicable check is already cached",
            ));
        }
        TurnEndLaunch::Skip(TurnEndSkip::TreeMatchesBase(names)) => {
            log::info!(
                "turn-end checks for job {}: sealed tree is identical to the base's; \
                 inheriting cached verdicts and running none of [{}]",
                short_id(job_id),
                names.join(", ")
            );
            return Ok(TurnEndDisposition::CacheCovered(
                "sealed tree matches the base tree",
            ));
        }
    };
    // 8. Yield to the node's own work before asking any machine for room. The
    // wave has spent nothing but runner-local planning up to here, so a withdrawal
    // that lands during the wait costs a placement and a partial compile less than
    // the same withdrawal landing mid-suite.
    let settle_started_at = now_unix_ms();
    let settled = defer_until_node_settles(orch, job_id, attempt_id, cancel).await;
    let settle_ms = now_unix_ms().saturating_sub(settle_started_at);
    if let WaveSettle::Cancelled { waited_ms, reason } = settled {
        log::info!(
            "turn-end checks for job {}: withdrawn after deferring {}s to the node's own work because {}; \
             no machine was ever asked",
            short_id(job_id),
            waited_ms / 1_000,
            reason.describe()
        );
        let carried = match orch.review_deferrals.unreviewed_for(job_id) {
            Some(unreviewed) => format!(
                "; its successor inherits the {}s this job has gone without review",
                unreviewed.as_secs()
            ),
            None => String::new(),
        };
        return Ok(TurnEndDisposition::Cancelled(format!(
            "withdrawn while deferring to the node's own work because {}, before taking admission{carried}",
            reason.describe()
        )));
    }

    // 9. Ask the cache again, now that the wait is over.
    //
    // The plan set was filtered before the deferral; a wave that waited minutes
    // for its node has given a sibling on the same branch, or the agent's own
    // `cairn check run`, time to publish a verdict for the very tree it is about
    // to check. Submitting the pre-wait plan set would execute those lanes and
    // then discard the results when the engine's cache phase answered them from
    // the stored verdict instead. The predicate is the engine's own, so a lane
    // held back here is exactly a lane the engine will report from reuse.
    let covered_db = db.clone();
    let covered_project = coords.project_id.clone();
    let covered_revision = governing_revision.clone();
    let mut reuse_gate = compile_gate.clone();
    for (plan, _) in &mut to_run {
        if let Some(warning) = review_executor_pin_warning(orch, checks.get(&plan.name)) {
            reuse_gate.proofs.remove(&plan.name);
            plan.reuse_refusal = Some(warning);
        } else if refresh_pins.contains(&plan.name) {
            plan.reuse_refusal =
                Some("the executor name is known again; refreshing the lane".into());
        }
    }
    let refreshed_holds = reuse_gate.refresh().await;
    let covered_lanes = to_run.clone();
    let submit = tokio::task::spawn_blocking(move || {
        lanes_to_submit(&covered_lanes, |plan, input_hash| {
            !refreshed_holds.contains_key(&plan.name)
                && crate::execution::checks::reusable_verdict_for_plan(
                    covered_db.clone(),
                    &covered_project,
                    &covered_revision,
                    plan,
                    input_hash,
                    TURN_END_EFFECTIVE_ENV,
                )
                .is_some()
        })
    })
    .await
    .map_err(|error| format!("turn-end reuse re-check task failed: {error}"))?;
    let reused = to_run.len() - submit.len();
    log::info!(
        "turn-end checks for job {}: launching {} of {} applicable check(s) [{}] over {} changed \
         file(s){}",
        short_id(job_id),
        submit.len(),
        to_run.len(),
        submit
            .iter()
            .map(|&index| to_run[index].0.name.as_str())
            .collect::<Vec<_>>()
            .join(", "),
        changed.len(),
        match reused {
            0 => String::new(),
            n => format!(
                "; {n} answered from verdicts recorded for this tree while the wave planned or \
                 deferred"
            ),
        }
    );

    // 10. Retain the job's earlier log evidence. Each settled request replaces
    // only its own suite's files; a held or cancelled sibling cannot erase a
    // finished suite's output.
    let log_dir = turn_end_log_dir(orch, job_id);
    prepare_log_dir(&log_dir);

    // The executor reports progress by original plan index. Each suite's
    // request runs independently, and its completion callback records onto
    // the same board before the turn's other requests finish.
    let board = review_wave_board(orch, job_id, &to_run);
    cancel.set_wave_board(board.clone());
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::check_result_cache_db_change("update", Some(job_id), None),
    );

    // 11. Build the changed-files override consumed by diff-scoped check scripts.
    // Cell checkouts are materialized at the immutable request base, so the
    // already-computed agent delta remains the canonical attribution source.
    // Turn-end waves plan only `when: review` suites, and the executor-protocol
    // comparison is a write-cadence suite, so no base-content bundle rides here.
    // The lint lane's base finding set does: it is how a branch's lint verdict
    // becomes a verdict about its diff (`execution::lint_baseline`).
    let mut extra_env = crate::execution::checks::check_transport_env(&changed, None);
    if to_run
        .iter()
        .any(|(plan, _)| crate::execution::lint_baseline::subtracts_base_findings(&plan.name))
    {
        extra_env.extend(
            base_findings
                .as_ref()
                .map(crate::execution::lint_baseline::lint_baseline_env),
        );
    }

    // 12. Submit each remaining miss as its own pure-verdict request. Each
    // request's callback feeds its suite through the canonical engine as that
    // request settles. Cache-covered suites are resolved separately, and
    // delivery waits for the whole set and stays in plan order.
    let timeouts: Vec<u32> = to_run
        .iter()
        .map(|(plan, _)| {
            resolve_check_timeout_ms(checks.get(&plan.name), DEFAULT_REVIEW_CHECK_TIMEOUT_MS)
        })
        .collect();
    let checks_tool_id = format!("turn-checks:{job_id}");
    // Resolved once, and handed to both the submission that reserves each item
    // and the runner that stores what comes back. A turn-end wave is where a
    // check with an unsatisfiable selector lives, so the fleet counter here is
    // what stops `executor-windows-check` re-arming on every commit.
    let infra_scopes = review_infra_scopes(
        orch,
        &coords.project_id,
        job_id,
        &sealed_commit,
        &coords.repository_path,
        workspace_policy.as_ref(),
        &to_run
            .iter()
            .map(|(plan, _)| review_check_placement_question(checks.get(&plan.name)))
            .collect::<Vec<_>>(),
    )
    .await;
    let sealed_coordinates: Vec<_> = to_run
        .iter()
        .map(|(_, input_hash)| {
            crate::execution::cache::SealedCheckCoordinate::new(
                &sealed_commit,
                governing_revision.clone(),
                &tree_hash,
                input_hash,
            )
        })
        .collect();
    let recorder = std::sync::Arc::new(ReviewGroupRecorder {
        orch: orch.clone(),
        db: db.clone(),
        project_id: coords.project_id.clone(),
        job_id: job_id.to_string(),
        attempt_id: attempt_id.to_string(),
        evaluated: sealed_commit.clone(),
        governing_revision: governing_revision.clone(),
        tree_hash: tree_hash.clone(),
        plans: to_run.clone(),
        sealed_coordinates,
        infra_scopes: infra_scopes.clone(),
        tool_use_id: checks_tool_id.clone(),
        board: board.clone(),
        log_dir,
        steps: ReviewPersistenceSteps::default(),
        outcomes: std::sync::Mutex::new(std::collections::HashMap::new()),
    });
    // Cache-only members need no placement callback. Resolve them once, before
    // submitting the misses; completed placement members never re-enter reuse.
    let cached_indices: Vec<_> = (0..to_run.len()).filter(|i| !submit.contains(i)).collect();
    recorder
        .record(cached_indices, std::collections::HashMap::new(), false)
        .await;
    if submit.is_empty() {
        log::info!(
            "turn-end checks for job {}: every applicable lane already holds a verdict for this \
             tree; taking no admission",
            short_id(job_id)
        );
    } else {
        let issue_id = issue_id_for_job(&owning, job_id).await;
        let project_caches = crate::runs::branch::resolve_automatic_check_project_caches(
            orch,
            &capture,
            attempt_id,
            issue_id.as_deref(),
        )
        .await?;
        let requests: Vec<_> = submit
            .iter()
            .map(|&index| {
                let (plan, input_hash) = &to_run[index];
                let item = PlannedCheckBatchItem {
                    explicit_executor_name: None,
                    sealed_workspace_check: sealed_workspace_check.clone(),
                    recording_plan: Some(
                        crate::execution::checks::CheckAdoptionRecordingPlan::new(
                            plan,
                            &recorder.sealed_coordinates[index],
                            job_id,
                            &checks_tool_id,
                            &extra_env,
                            &CheckProducer::new(CheckConsumer::TurnEnd, attempt_id),
                        ),
                    ),
                    index,
                    name: plan.name.clone(),
                    input_hash: input_hash.clone(),
                    resource_identity: CheckResourceIdentityInput::Configured {
                        name: plan.name.clone(),
                        check: checks
                            .get(&plan.name)
                            .expect("planned check must retain its configured definition")
                            .clone(),
                        memory_class: plan.memory_class,
                    },
                    command: plan.command.clone(),
                    stream_id: crate::runs::batches::checks::check_stream_id(
                        &checks_tool_id,
                        index,
                    ),
                    env: extra_env.clone(),
                    verdict_environment_names: plan.verdict_environment_names.clone(),
                    timeout_ms: timeouts[index].into(),
                    executor: checks
                        .get(&plan.name)
                        .and_then(|check| check.executor.clone()),
                    verdict_platforms: checks
                        .get(&plan.name)
                        .map(crate::execution::check_identity::verdict_platforms)
                        .unwrap_or_default(),
                    resource_class: plan.resource_class,
                    infra_scopes: infra_scopes[index].clone(),
                    avoid_executor_ids: Vec::new(),
                };
                PlannedCheckRequest {
                    producer: CheckProducer::new(CheckConsumer::TurnEnd, attempt_id),
                    project_id: coords.project_id.clone(),
                    repository: canonical_repo.clone(),
                    store_dir: store_dir.clone(),
                    sealed_commit: sealed_commit.clone(),
                    requesting_job_id: job_id.to_string(),
                    owner: cairn_common::executor_protocol::CellOwnerRef {
                        project_id: coords.project_id.clone(),
                        project_key: Some(coords.project_key.clone()),
                        issue_number: Some(coords.number),
                        job_id: Some(job_id.to_string()),
                        execution_seq: Some(coords.exec_seq),
                        node_kind: Some(coords.node_segment.clone()),
                    },
                    priority: CellPriority::ReviewCheck,
                    env: extra_env.clone(),
                    item,
                    run_context: None,
                    status_board: Some(board.for_lane(index)),
                    on_complete: Some(recorder.callback()),
                    // A turn-end request answers for one node's own tip, so no
                    // other request asks its question and there is nothing for
                    // it to displace.
                    seat: cairn_fleet::seat::CheckSeat::Ordinary,
                    publication: None,
                }
            })
            .collect();
        // The last decision before the machine is asked for anything. Everything
        // since the first check took minutes, and a merge landing inside that window
        // is exactly the specimen this closes: the wave withdraws here having taken
        // no admission, rather than composing a red infrastructure check out of a
        // teardown Cairn performed itself.
        if let WaveLaunchability::Withdrawn(withdrawal) = turn_end_launchability(orch, job_id).await
        {
            log::info!(
                "turn-end checks for job {}: {}; withdrawing {} planned check(s) before submission",
                short_id(job_id),
                withdrawal.describe(),
                submit.len()
            );
            return Ok(TurnEndDisposition::Withdrawn(withdrawal.describe()));
        }
        transition_turn_end_attempt(orch, job_id, attempt_id, "submitted", None)?;
        record_wave_submission(
            &owning,
            job_id,
            attempt_id,
            settle_ms,
            now_unix_ms(),
            budgets.review_wave_ms(),
        )
        .await;
        cancel.mark_wave_submitted();
        tokio::select! {
            biased;
            reason = cancel.cancelled() => {
                log::info!(
                    "turn-end checks for job {}: cancelled mid-suite because {}; abandoning {} check(s)",
                    short_id(job_id),
                    reason.describe(),
                    submit.len()
                );
                // Returning drops every request's future, and that is the
                // whole cancellation: each lane's subscriber guard releases
                // this turn's interest, and a shared execution keeps running for
                // whoever else in this job still waits on it — a manual check,
                // a write-cadence check, a merge gate. A job-wide cancel here
                // detached those consumers too, and they read it as the
                // machine vanishing.
                let _ = orch
                    .services
                    .emitter
                    .emit("substrate-health-change", serde_json::json!({}));
                return Ok(TurnEndDisposition::Cancelled(format!(
                    "cancelled while the check wave was submitted because {}",
                    reason.describe()
                )));
            }
            submitted = futures_util::future::join_all(
                requests
                    .into_iter()
                    .map(|request| {
                        let index = request.item.index;
                        let gate = &compile_gate;
                        let recorder = &recorder;
                        let project_caches = project_caches.clone();
                        async move {
                            if let Some(held) = crate::execution::checks::submit_turn_end_check_with_compile_gate(
                                orch, request, gate, project_caches,
                            ).await? {
                                recorder.board.transition(index, "unverified", Some(held.output_tail.clone()));
                                recorder.outcomes.lock().unwrap().insert(index, held);
                            }
                            Ok::<(), String>(())
                        }
                    }),
            ) => {
                let refused: Vec<String> =
                    submitted.into_iter().filter_map(Result::err).collect();
                if !refused.is_empty() {
                    return Err(format!(
                        "turn-end check request configuration failed: {}",
                        refused.join("; ")
                    ));
                }
            }
        };
    }
    // Every final group must acknowledge receipt. Report a missing callback as
    // a coordinator fault rather than panicking or inventing a code verdict.
    let missing: Vec<_> = {
        let completed = recorder.outcomes.lock().unwrap();
        (0..to_run.len())
            .filter(|index| !completed.contains_key(index))
            .collect()
    };
    if !missing.is_empty() {
        recorder
            .record_completion_failure(
                &missing,
                "final placement group returned without completing its persistence callback",
            )
            .await;
    }
    // Consuming completed values avoids an aggregate second observation/cache alias.
    let outcomes = {
        let mut completed = recorder.outcomes.lock().unwrap();
        (0..to_run.len())
            .map(|index| {
                completed
                    .remove(&index)
                    .expect("every final group must complete its persistence callback")
            })
            .collect::<Vec<_>>()
    };

    if !submit.is_empty() {
        let recorded: Vec<String> = submit
            .iter()
            .filter_map(|&index| outcomes[index].recorded.as_ref())
            .map(|recorded| recorded.id.clone())
            .collect();
        record_wave_finish(&owning, job_id, attempt_id, now_unix_ms(), &recorded).await;
    }

    // Read once, here: a stop that begins after every lane has recorded its
    // verdict changes nothing about them, and the settlement below may itself
    // run seconds into the stop (cairn/6274's was persisted five seconds in).
    let runner_stopping = orch.fleet.runner_stopping_since().is_some();
    let cancelled = cancelled_lanes(&to_run, &outcomes, runner_stopping);
    if !cancelled.is_empty() {
        record_cancelled_lanes(&owning, job_id, attempt_id, &cancelled).await?;
        log::info!(
            "turn-end checks for job {}: {} of {} lane(s) cancelled before a verdict [{}]{}",
            short_id(job_id),
            cancelled.len(),
            to_run.len(),
            cancelled
                .iter()
                .map(|lane| format!("{}: {}", lane.name, lane.cause))
                .collect::<Vec<_>>()
                .join("; "),
            if runner_stopping {
                "; the runner is stopping, so the next boot re-runs this wave"
            } else {
                ""
            }
        );
    }

    let verdicts: Vec<String> = outcomes
        .iter()
        .map(|o| {
            let machine = o
                .recorded
                .as_ref()
                .and_then(|recorded| recorded.executor_id.as_deref())
                .map(|id| format!(", {}", orch.fleet.executor_name_for_text(id)))
                .unwrap_or_default();
            format!(
                "{}={} ({}ms{machine})",
                o.name,
                if o.passed { "pass" } else { "fail" },
                o.duration_ms
            )
        })
        .collect();

    // Nudge any live PR-node / `/checks` view to re-render with the fresh verdicts.
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::check_result_cache_db_change("update", Some(job_id), None),
    );

    // 13. Deliver one push per distinct check state. Red execution evidence is
    // deliberately not reusable, so the attention ledger, not the result cache,
    // owns notification dampening. The stable lane-state key records green/red
    // transitions without treating volatile execution detail as a new state.
    let checks_uri = checks_uri_for_job(&coords);
    let TurnCheckOutcomeDelivery {
        fingerprint,
        any_genuine_failed,
        delivery,
        wake: effective_wake,
    } = deliver_turn_check_outcomes(
        &owning,
        job_id,
        &checks_uri,
        &tree_hash,
        &sealed_commit,
        &outcomes,
    )
    .await?;

    log::info!(
        "turn-end checks for job {}: completed{} \u{2014} [{}] \u{2192} {}",
        short_id(job_id),
        if any_genuine_failed { " red" } else { "" },
        verdicts.join(", "),
        match effective_wake {
            Some(attention_push::Wake::Passive) => "passive",
            Some(_) => "wake",
            None => "unchanged",
        }
    );

    if delivery == TurnCheckDelivery::Suppress {
        log::info!(
            "turn-end checks for job {}: deduped unchanged check state",
            short_id(job_id)
        );
    } else {
        let TurnCheckDelivery::Deliver(decision) = delivery else {
            unreachable!("suppression handled above")
        };
        log::info!(
            "turn-end checks for job {}: delivery decision {}",
            short_id(job_id),
            decision
        );
        if effective_wake == Some(attention_push::Wake::Wake) {
            if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
                orch,
                job_id,
                crate::messages::queued::DeliveryUrgency::Steer,
            ) {
                log::warn!(
                    "turn-check failure wake for job {} failed: {}",
                    short_id(job_id),
                    error
                );
            }
        }
    }

    if reports_fresh_infrastructure(&outcomes) {
        if let (Some(issue_id), Some(fingerprint)) = (
            issue_id_for_job(&owning, job_id).await,
            fingerprint.as_deref(),
        ) {
            let operator_key = format!("turn-checks-infrastructure:{checks_uri}");
            match crate::orchestrator::parent_wake::queue_passive_parent_push(
                &owning,
                &issue_id,
                &checks_uri,
                &operator_key,
                fingerprint,
            )
            .await
            {
                Ok(true) => log::info!(
                    "turn-end checks for job {}: queued passive infrastructure signal",
                    short_id(job_id)
                ),
                Ok(false) => log::debug!(
                    "turn-end checks for job {}: infrastructure signal deduped or has no parent route",
                    short_id(job_id)
                ),
                Err(error) => log::warn!(
                    "turn-end checks for job {}: failed to route infrastructure signal: {}",
                    short_id(job_id),
                    error
                ),
            }
        } else {
            log::warn!(
                "turn-end checks for job {}: infrastructure signal fingerprint or parent issue unavailable",
                short_id(job_id)
            );
        }
    }
    if cancelled.is_empty() {
        Ok(TurnEndDisposition::CompletedWithDelivery)
    } else {
        Ok(TurnEndDisposition::LanesCancelled {
            reason: lanes_cancelled_reason(&cancelled, to_run.len(), runner_stopping),
            by_runner_stop: runner_stopping,
        })
    }
}

/// One verdict the `pinBump` gate will require of a bump: a check on a platform.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct PinBumpLane {
    check: String,
    platform: String,
}

impl std::fmt::Display for PinBumpLane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} on {}", self.check, self.platform)
    }
}

/// The `pinBump` lanes a wave owes the change it checks: for every pin the
/// target's `pinBumps` declares that `changed` touches, each of that spec's
/// checks on each of its platforms (`PinBumpSpec::verdict_lanes`, the same
/// enumeration the gate requires), deduplicated and sorted. Empty for a change
/// that touches no declared pin, and for a target with no project config.
///
/// `target_config` is `.cairn/config.yaml` at the integration target's tip, never
/// the head's, so a branch that edits `pinBumps` changes neither its gate nor
/// its lanes.
fn pin_bump_lanes_owed(
    target_config: Option<&str>,
    changed: &[GraphFileChange],
) -> Result<Vec<PinBumpLane>, String> {
    let Some(text) = target_config else {
        return Ok(Vec::new());
    };
    let (settings, _) = crate::config::project_settings::parse_project_settings(text)?;
    let touched = |pin: &str| {
        changed
            .iter()
            .any(|file| file.path == pin || file.previous_path.as_deref() == Some(pin))
    };
    let lanes: BTreeSet<PinBumpLane> = settings
        .pin_bumps
        .unwrap_or_default()
        .values()
        .filter(|spec| touched(&spec.pin))
        .flat_map(|spec| spec.verdict_lanes())
        .map(|(check, platform)| PinBumpLane { check, platform })
        .collect();
    Ok(lanes.into_iter().collect())
}

/// A wave's `pinBump` lanes, running in a task of their own. Dropping this
/// aborts them, so they never outlive the wave that requested them.
struct PinBumpLanesTask(tokio::task::JoinHandle<()>);

impl PinBumpLanesTask {
    async fn finish(mut self) {
        let _ = (&mut self.0).await;
    }
}

impl Drop for PinBumpLanesTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Where a wave's `pinBump` lanes run and record: the wave's own job and
/// project, the head it sealed, and the target tip its diff was measured from.
struct PinBumpLaneScope {
    job_id: String,
    project_id: String,
    project_key: String,
    repository_path: String,
    head: String,
    target_head: String,
    capture: crate::runs::branch::CapturedRevision,
}

#[allow(clippy::too_many_arguments)]
fn launch_pin_bump_lanes(
    orch: &Orchestrator,
    db: std::sync::Arc<LocalDb>,
    job_id: &str,
    coords: &JobCoords,
    head: &str,
    target_head: &str,
    capture: crate::runs::branch::CapturedRevision,
    lanes: Vec<PinBumpLane>,
) -> PinBumpLanesTask {
    log::info!(
        "turn-end checks for job {}: the head changes a pin the target's pinBumps declares, so this wave also requests [{}], each on its own platform",
        short_id(job_id),
        lanes
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    );
    let scope = PinBumpLaneScope {
        job_id: job_id.to_string(),
        project_id: coords.project_id.clone(),
        project_key: coords.project_key.clone(),
        repository_path: coords.repository_path.clone(),
        head: head.to_string(),
        target_head: target_head.to_string(),
        capture,
    };
    let orch = orch.clone();
    PinBumpLanesTask(cairn_common::task::spawn(async move {
        let results = futures_util::future::join_all(
            lanes
                .iter()
                .map(|lane| run_pin_bump_lane(&orch, db.clone(), &scope, lane)),
        )
        .await;
        for (lane, result) in lanes.iter().zip(results) {
            match result {
                Ok(summary) => log::info!(
                    "turn-end checks for job {}: pinBump lane {lane}: {summary}",
                    short_id(&scope.job_id)
                ),
                Err(error) => log::warn!(
                    "turn-end checks for job {}: pinBump lane {lane} recorded no verdict: {error}",
                    short_id(&scope.job_id)
                ),
            }
        }
    }))
}

/// One `pinBump` lane, exactly as `cairn check run <check> --os <platform>`
/// at the wave's head would run it: the contract its head declares, placement
/// narrowed to the platform, reuse limited to that platform's verdicts, and the
/// observation recorded against this job where the gate reads it. A platform
/// with no machine waits or refuses the way any placed lane does.
async fn run_pin_bump_lane(
    orch: &Orchestrator,
    db: std::sync::Arc<LocalDb>,
    scope: &PinBumpLaneScope,
    lane: &PinBumpLane,
) -> Result<String, String> {
    let placement = crate::execution::check_placement::CheckPlacementOverride::new(
        cairn_common::executor_protocol::ExecutorSelector {
            os: Some(lane.platform.clone()),
            ..Default::default()
        },
        cairn_common::executor_protocol::CheckSelectorSource::Explicit,
    )?;
    let mut contract = resolve_check_contract_at_commit(
        orch,
        db.clone(),
        CheckRunTarget {
            job_id: scope.job_id.clone(),
            project_id: scope.project_id.clone(),
            project_key: scope.project_key.clone(),
            repository_path: scope.repository_path.clone(),
            attribution_target: scope.target_head.clone(),
            attribution_commit: None,
        },
        scope.head.clone(),
        &lane.check,
        Some(&placement),
        cairn_fleet::check_declaration::RequestedSelection::Full,
    )
    .await?;
    let cache_scope = format!(
        "turn-checks:{}:pin-bump:{}:{}",
        scope.job_id, lane.check, lane.platform
    );
    let issue = issue_id_for_job(&db, &scope.job_id).await;
    contract.project_caches = crate::runs::branch::resolve_automatic_check_project_caches(
        orch,
        &scope.capture,
        &cache_scope,
        issue.as_deref(),
    )
    .await?;
    let result = execute_check_contract(
        orch,
        db,
        contract,
        CheckRunProducer {
            identity: CheckProducer::new(CheckConsumer::Requested, &scope.job_id),
            adopt: None,
            tool_use_id: format!(
                "turn-checks:{}:pin-bump:{}:{}",
                scope.job_id, lane.check, lane.platform
            ),
            node_kind: format!("pin-bump {}", lane.platform),
            owner_job_id: Some(scope.job_id.clone()),
            seat: cairn_fleet::seat::CheckSeat::Ordinary,
        },
        false,
        std::sync::Arc::new(|_| {}),
    )
    .await?;
    let verdict = match &result.no_verdict {
        Some(no_verdict) => format!("no verdict ({}: {})", no_verdict.kind, no_verdict.cause),
        None if result.passed => "passed".to_string(),
        None => "failed".to_string(),
    };
    Ok(format!(
        "{verdict}, {} ({})",
        result.disposition,
        result
            .observation_ref
            .as_deref()
            .unwrap_or("no observation recorded")
    ))
}

const TURN_CHECK_FINGERPRINT_VERSION: &str = "turn-check-state-v3";

fn normalized_salient(value: &str) -> Option<String> {
    let normalized = value.replace("\r\n", "\n").replace('\r', "\n");
    let trimmed = normalized.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return None;
    }
    Some(trimmed.to_string())
}

/// The loop-break gate: split a wave's plans into the ones that go on to
/// submission and the names infrastructure suppression holds back, re-stamping
/// each held-back lane onto this head.
///
/// A lane in `unplaceable` always goes on, whatever its counters say. A bound
/// describes failures that happened while some machine could take the lane; once
/// none can, re-stamping that suppression would report a repair that can no
/// longer happen, and would keep an infrastructure row current for the dormant
/// re-arm to keep nominating. Submission refuses it as not placeable instead.
/// The bounded rows themselves are left exactly as they are: they are still the
/// record of what happened, and still bound the lane if a machine returns.
#[allow(clippy::too_many_arguments)]
/// The placement question a review-cadence check asks. It also names the fleet
/// counter that bounds the check, so every site that reads or charges that
/// counter for a review check has to ask it identically.
pub(crate) fn review_check_placement_question(
    check: Option<&crate::config::project_settings::CheckCommand>,
) -> crate::execution::checks::CheckPlacementQuestion {
    crate::execution::checks::CheckPlacementQuestion {
        explicit_executor_name: None,
        selector: check.and_then(|check| check.executor.clone()),
        verdict_platforms: check
            .map(crate::execution::check_identity::verdict_platforms)
            .unwrap_or_default(),
        compiles_rust: check.is_some_and(|check| {
            crate::execution::checks::CheckPlacementQuestion::command_compiles_rust(&check.command)
        }),
    }
}

/// When a name is restored without a configuration edit, a fresh answer at
/// this head clears its old warning. Reusing an older green would leave the
/// warning standing: a reuse alias is not fresh evidence.
fn pending_executor_pin_refreshes(
    db: &std::sync::Arc<LocalDb>,
    project: &str,
    checks: &std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
    head: crate::execution::cache::HeadVerdictKeys<'_>,
) -> std::collections::HashSet<String> {
    let pinned_inputs: std::collections::HashMap<_, _> = head
        .input_hashes
        .iter()
        .filter(|(name, _)| {
            checks
                .get(*name)
                .and_then(|check| check.executor.as_ref())
                .and_then(|selector| selector.name.as_ref())
                .is_some()
        })
        .map(|(name, input)| (name.clone(), input.clone()))
        .collect();
    if pinned_inputs.is_empty() {
        return std::collections::HashSet::new();
    }
    let head = crate::execution::cache::HeadVerdictKeys {
        input_hashes: &pinned_inputs,
        ..head
    };
    let rows = crate::execution::checks::head_verdicts(
        db.clone(),
        project,
        checks,
        head,
        &std::collections::HashMap::new(),
    );
    match rows {
        Ok(rows) => rows
            .into_iter()
            .filter(|lane| {
                lane.row.failure_kind.as_deref()
                    == Some(CheckFailureKind::UnknownExecutorName.as_str())
            })
            .map(|lane| lane.row.check_name)
            .collect(),
        Err(error) => {
            log::warn!("turn-end checks: cannot read prior executor pin warnings: {error}");
            pinned_inputs.into_keys().collect()
        }
    }
}

fn review_executor_pin_warning(
    orch: &Orchestrator,
    check: Option<&crate::config::project_settings::CheckCommand>,
) -> Option<String> {
    crate::execution::checks::unknown_executor_name_warning(
        &orch.fleet,
        check.and_then(|check| check.executor.as_ref()),
    )
}

/// The suppression scope sets a review wave for `job_id` at `commit` reads and
/// charges, one per placement question, in order.
///
/// These are the only scopes the lane breaker is armed on: a review wave is
/// the cadence that re-ran an identically failing lane hundreds of times
/// (cairn/5357), and every other cadence must stay able to run it.
pub(crate) async fn review_infra_scopes(
    orch: &Orchestrator,
    project_id: &str,
    job_id: &str,
    commit: &str,
    repository: &str,
    workspace_policy: Option<&crate::config::project_settings::ExecutionProjectPolicy>,
    questions: &[crate::execution::checks::CheckPlacementQuestion],
) -> Vec<crate::execution::cache::InfraScopes> {
    crate::execution::checks::plan_infra_scopes(
        Some(orch),
        crate::execution::checks::InfraScopeInputs {
            project_id,
            job_id,
            commit_sha: commit,
            repository,
            workspace_policy,
            mutation_policy: crate::fleet::MutationPolicy::PureVerdict,
            work_class: crate::fleet::PlacementWorkClass::ReviewChecks,
        },
        questions,
    )
    .await
    .into_iter()
    .map(|scopes| crate::execution::cache::InfraScopes {
        lane_breaker: true,
        ..scopes
    })
    .collect()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn hold_back_suppressed(
    db: &std::sync::Arc<LocalDb>,
    project_id: &str,
    tree_hash: &str,
    job_id: &str,
    commit: &str,
    plans: Vec<CheckPlan>,
    input_hashes: &std::collections::HashMap<String, String>,
    infra_scopes: &std::collections::HashMap<String, crate::execution::cache::InfraScopes>,
    unplaceable: &std::collections::HashSet<String>,
) -> (Vec<(CheckPlan, String)>, Vec<String>) {
    let mut to_run: Vec<(CheckPlan, String)> = Vec::new();
    let mut suppressed: Vec<String> = Vec::new();
    for plan in plans {
        let input_hash = input_hashes
            .get(&plan.name)
            .expect("every configured check is keyed at the sealed tree")
            .clone();
        if unplaceable.contains(&plan.name) {
            to_run.push((plan, input_hash));
            continue;
        }
        // Turn-end checks are fleet-backed. Placement has not happened yet,
        // so a coordinator-local observation cannot prove the environment of
        // the executor that will be selected. Preserve infrastructure
        // suppression, but fail safe by sending every otherwise runnable plan
        // to fleet admission until selection supplies trusted identity.
        match crate::execution::cache::get_suppressed_check_result(
            db.clone(),
            project_id,
            &plan.name,
            &input_hash,
            &infra_scopes[&plan.name],
        ) {
            Ok(Some(bounded)) => {
                crate::execution::checks::record_suppressed_check(
                    db, tree_hash, job_id, commit, &plan.name, &bounded,
                );
                suppressed.push(plan.name.clone());
            }
            _ => to_run.push((plan, input_hash)),
        }
    }
    (to_run, suppressed)
}

/// The wake identity of a settled wave: its sealed tree plus the actionable
/// verdict of every lane that produced one, `pass` or `fail`.
///
/// A lane without a verdict about the change is left out entirely rather than
/// recorded as "no verdict", because one of the shapes such a lane arrives in
/// is absence: the turn-end pre-filter drops a suppressed lane before it runs,
/// while the engine hands back the same suppression as a present outcome whose
/// stored `failure_kind` may be any infrastructure kind. Only exclusion lets a
/// fresh substrate failure, either suppression shape, and a missing lane all
/// collapse to one identity, which they must, because they render identically
/// and give the author nothing to act on (cairn/4820). For the same reason a
/// genuine failure's kind and text are not identity: an OOM kill flapping with
/// an ordinary failure on the same tree is the same red to the author.
///
/// Fails open (`None`, delivered every time) only when identity is genuinely
/// ambiguous: no salient tree, no outcomes at all, or a pass that claims a
/// failure kind. A suite whose every lane lacks a verdict still has an identity,
/// the tree alone, so its passive deliveries keep dampening.
fn turn_check_fingerprint(tree_hash: &str, outcomes: &[CheckOutcome]) -> Option<String> {
    let tree_hash = normalized_salient(tree_hash)?;
    let canonical: Vec<(String, &str)> = actionable_lanes(outcomes)?
        .into_iter()
        .map(|(name, verdict, _)| (name, verdict))
        .collect();
    let payload =
        serde_json::to_vec(&(TURN_CHECK_FINGERPRINT_VERSION, tree_hash, canonical)).ok()?;
    Some(format!("sha256:{:x}", Sha256::digest(payload)))
}

/// Every lane with an actionable verdict, `pass` or `fail`, sorted by name;
/// see [`turn_check_fingerprint`] for why a lane without one is left out and
/// when identity fails open (`None`).
fn actionable_lanes(
    outcomes: &[CheckOutcome],
) -> Option<Vec<(String, &'static str, &CheckOutcome)>> {
    if outcomes.is_empty() {
        return None;
    }
    let mut lanes = Vec::with_capacity(outcomes.len());
    for outcome in outcomes {
        let name = normalized_salient(&outcome.name)?;
        let verdict = if outcome.passed {
            if outcome.failure_kind.is_some() {
                return None;
            }
            "pass"
        } else if outcome.is_genuine_failure() {
            "fail"
        } else {
            continue;
        };
        lanes.push((name, verdict, outcome));
    }
    lanes.sort_by(|left, right| left.0.cmp(&right.0));
    Some(lanes)
}

const TURN_CHECK_NEWS_VERSION: &str = "turn-check-news-v1";

/// What a turn-end notice tells its node, independent of the tree it ran on:
/// each lane's actionable verdict and, for a red test lane whose run named its
/// failures, each failing test identity with its failure signature
/// ([`crate::execution::checks_main::failure_signature`], read through
/// [`crate::execution::checks_base::failing_outcome_tests`], the same
/// signature main's cadence and base attribution compare). A test newly red, a
/// still-red test whose signature moved, a test recovered, and a lane flipping
/// all move it; a base advance that re-ran the same reds does not. A red lane
/// whose run named no failures (a lint, a typecheck) is its verdict alone.
///
/// Non-verdict lanes are excluded exactly as in [`turn_check_fingerprint`]:
/// the builder has no standing over infrastructure churn (cairn/4820).
fn turn_check_news(outcomes: &[CheckOutcome]) -> Option<String> {
    /// A lane's name, its verdict, and for a red test lane its failing tests
    /// with their signatures.
    type NewsLane<'a> = (String, &'a str, Option<Vec<(String, String)>>);
    let canonical: Vec<NewsLane<'_>> = actionable_lanes(outcomes)?
        .into_iter()
        .map(|(name, verdict, outcome)| {
            let failing = (verdict == "fail")
                .then(|| crate::execution::checks_base::failing_outcome_tests(outcome))
                .flatten()
                .map(|failures| {
                    let mut tests: Vec<(String, String)> = failures
                        .into_iter()
                        .map(|failure| (failure.name, failure.signature.unwrap_or_default()))
                        .collect();
                    tests.sort();
                    tests.dedup();
                    tests
                });
            (name, verdict, failing)
        })
        .collect();
    let payload = serde_json::to_vec(&(TURN_CHECK_NEWS_VERSION, canonical)).ok()?;
    Some(format!("sha256:{:x}", Sha256::digest(payload)))
}

/// The wake level a delivered turn-end notice is pushed at. It wakes only
/// when its news moved since the last notice the node received on this key
/// and it carries something to act on: a genuine red, or the recovery of one.
/// An unchanged notice, a green after a green, and a wave whose only red is
/// Cairn's own infrastructure ride along `Passive`: delivered and recorded on
/// `/checks` without costing a turn. Unknown news (identity failed open, or a
/// stored notice older than `news`) counts as changed. Pure, so the decision
/// is unit-tested.
fn notice_wake(
    previous: Option<&TurnCheckNotice>,
    notice: &TurnCheckNotice,
) -> attention_push::Wake {
    let changed = match (
        previous.and_then(|previous| previous.news.as_deref()),
        notice.news.as_deref(),
    ) {
        (Some(previous), Some(current)) => previous != current,
        _ => true,
    };
    let recovered = previous.is_some_and(|previous| previous.red);
    if changed && (notice.red || recovered) {
        attention_push::Wake::Wake
    } else {
        attention_push::Wake::Passive
    }
}

/// Whether this wave carries infrastructure news for the parent's passive
/// operator signal: a lane that actually ran into a substrate failure on this
/// wave. A suppressed lane does not count, whichever gate caught it. A lane is
/// only suppressed after repeated fresh infrastructure failures, each of which
/// already reached the parent, and the suppression itself is the absence of a
/// run, which `/checks` shows. Counting it would also make the signal depend on
/// whether the pre-filter (which drops the lane) or submission (which keeps it
/// with its stored kind) did the suppressing.
fn reports_fresh_infrastructure(outcomes: &[CheckOutcome]) -> bool {
    outcomes.iter().any(|outcome| {
        !outcome.passed
            && outcome.suppressed_after.is_none()
            && !outcome
                .failure_kind
                .is_some_and(CheckFailureKind::attempted_nothing)
            && outcome
                .failure_kind
                .is_some_and(CheckFailureKind::is_infrastructure)
    })
}

/// First 8 chars of a job id for log lines (mirrors the ids elsewhere in this
/// module), clamped so a short id never panics.
fn short_id(job_id: &str) -> &str {
    &job_id[..job_id.len().min(8)]
}

/// Render the `### Systematic checks` section for a node job: the "running" live
/// log tail while a suite is in flight, plus the cached per-check verdicts for the
/// node's current sealed tree. Returns `None` when there is nothing to show (no
/// resolvable worktree/tree, and neither a running suite nor any cached verdict) —
/// callers omit the section entirely. Shared by the PR-node view and the `/checks`
/// read projection; `detail` is how much of a queued lane's placement account
/// each inlines.
pub async fn render_turn_end_checks_section(
    orch: &Orchestrator,
    job_id: &str,
    detail: PlacementDetail,
) -> Option<String> {
    if let Some(retired) = crate::execution::checks_status::node_retirement(orch, job_id).await {
        let statuses = crate::execution::checks_status::node_check_statuses(orch, job_id).await;
        let mut section = format_retired_checks_section(&retired, statuses.as_deref());
        if let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
            if let Ok(Some(evidence)) = db
                .query_text(
                    "SELECT a.branch_advance_reason FROM jobs j
                 JOIN turn_end_check_attempts a ON a.id=j.turn_end_check_attempt_id WHERE j.id=?1",
                    (job_id.to_string(),),
                )
                .await
            {
                if !evidence.is_empty() {
                    section.push_str(&evidence);
                    section.push('\n');
                }
            }
        }
        return Some(section);
    }
    let statuses = crate::execution::checks_status::node_check_statuses(orch, job_id).await;
    let live = orch.turn_end_check_runtime_status(job_id).is_some();
    let header = review_progress_header(orch, job_id).await;
    let quiet = move || async move {
        !live
            && !crate::execution::checks_status::has_recorded_wave(orch, job_id).await
            && orch.review_deferrals.unreviewed_for(job_id).is_none()
    };
    let Some(statuses) = statuses else {
        if quiet().await {
            return None;
        }
        return Some(format!(
            "\n### Systematic checks\n\n{header}\n\nCurrent lanes could not be read.\n"
        ));
    };
    if statuses.is_empty() && quiet().await {
        return None;
    }
    // A summary needs somewhere the full account can be read; a node whose
    // `/checks` cannot be addressed keeps the account inline instead.
    let full_account = match detail {
        PlacementDetail::Full => None,
        PlacementDetail::Summary => {
            match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
                Ok(db) => cairn_core_base::jobs::queries::home_uri_for_job(&db, job_id)
                    .await
                    .ok()
                    .flatten()
                    .map(|home| format!("{home}/checks")),
                Err(_) => None,
            }
        }
    };
    let mut section = format_checks_section_under(
        Some(&header),
        &statuses,
        crate::execution::checks_status::WaveCadence::of(orch, job_id),
        full_account.as_deref(),
    )?;
    // A red lane over declared outputs a replay left stale says so: the
    // regeneration failed, and the lane is red for that reason.
    let failed: Vec<String> = statuses
        .iter()
        .filter(|lane| lane.state == crate::execution::checks_status::NodeCheckState::Failed)
        .map(|lane| lane.name.clone())
        .collect();
    for line in
        crate::orchestrator::base_advance::regenerate::failed_lane_lines(orch, job_id, &failed)
            .await
    {
        section.push_str(&format!("\n⚠️ {line}\n"));
    }
    Some(section)
}

fn now_unix_ms() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

/// The line above a running review wave's lanes: the head it checks, how long
/// ago it reached the fleet, the attempt it answers for, and the machine that
/// claimed it.
fn wave_header(status: &crate::orchestrator::TurnEndCheckRuntimeStatus, now: u64) -> String {
    use cairn_core_base::duration::human_duration;
    let head = &status.plan.head[..status.plan.head.len().min(12)];
    let attempt = &status.attempt_id;
    match status.submitted_at_unix_ms {
        Some(at) => {
            let machine = status
                .board
                .as_ref()
                .and_then(CheckStatusBoard::executor)
                .map(|machine| format!(", on {machine}"))
                .unwrap_or_default();
            // Each lane's own line carries its capacity or cell wait, so the
            // header names none of them.
            let unreported = if status.board.is_some() {
                ""
            } else {
                "\n\nFleet dispatch progress has not yet been reported."
            };
            format!(
                "Review wave for `{head}`: submitted {} ago (attempt `{attempt}`){machine}{unreported}",
                human_duration(now.saturating_sub(at))
            )
        }
        None => format!(
            "Review wave for `{head}`: planned {} ago, not yet submitted (attempt `{attempt}`)",
            human_duration(now.saturating_sub(status.planned_at_unix_ms))
        ),
    }
}

/// The wait ledger is elapsed debt, not proof that a wave is still polling it.
/// Read the active attempt before attributing a wait to the node's own work.
async fn review_progress_header(orch: &Orchestrator, job_id: &str) -> String {
    let runtime = orch.turn_end_check_runtime_status(job_id);
    let mut header = match runtime.as_ref() {
        Some(status) => wave_header(status, now_unix_ms()),
        None => latest_attempt_absence(orch, job_id).await,
    };
    if let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        if let Some(runtime) = runtime.as_ref() {
            match db.query_text(
                "SELECT branch_advance_reason FROM turn_end_check_attempts WHERE id=?1 AND job_id=?2",
                (runtime.attempt_id.clone(), job_id.to_string()),
            ).await {
                Ok(Some(evidence)) if !evidence.is_empty() => {
                    header.push('\n');
                    header.push_str(&evidence);
                }
                Err(error) => header.push_str(&format!("\n\nBranch-advance evidence unreadable: {error}")),
                _ => {}
            }
        }
        if let Some(line) = recorded_wave_timing(&db, job_id)
            .await
            .as_ref()
            .and_then(wave_budget_line)
        {
            header.push_str("\n\n");
            header.push_str(&line);
        }
    }
    if let Some(unreviewed) = orch.review_deferrals.unreviewed_for(job_id) {
        let phase = if !orch.turn_end_checks_in_flight(job_id) {
            ReviewWaitPhase::NoWave
        } else {
            let attempt = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await
            {
                Ok(db) => current_turn_end_attempt(&db, job_id).await.ok().flatten(),
                Err(_) => None,
            };
            match attempt.as_ref().map(|attempt| attempt.state.as_str()) {
                Some("deferred") => ReviewWaitPhase::NodeWork,
                Some(_) => ReviewWaitPhase::Preparing,
                None => ReviewWaitPhase::Unknown,
            }
        };
        header.push_str("\n\n");
        header.push_str(&deferral_line(unreviewed.as_millis() as u64, phase));
    }
    header
}

#[derive(Clone, Copy)]
enum ReviewWaitPhase {
    NodeWork,
    Preparing,
    NoWave,
    Unknown,
}

fn deferral_line(unreviewed_ms: u64, phase: ReviewWaitPhase) -> String {
    use cairn_core_base::duration::human_duration;
    let progress = match phase {
        ReviewWaitPhase::NodeWork => "The active wave is deferring to this node's own work.",
        ReviewWaitPhase::Preparing => "A wave is active and preparing to request fleet work.",
        ReviewWaitPhase::Unknown => "A wave is active, but its current wait could not be read.",
        ReviewWaitPhase::NoWave => {
            "No review wave is spawned; this is not an active node-work deferral or a fleet capacity queue."
        }
    };
    format!(
        "Outstanding review wait: {} since node-work deferral began. {progress} \
         The {} ceiling releases node-work deferral; it does not guarantee fleet admission or \
         an available cell. Submitted lanes report their capacity and cell waits separately.",
        human_duration(unreviewed_ms),
        human_duration(WAVE_SETTLE_CEILING_MS)
    )
}

/// The same progress account as the section header when there are no lanes to
/// render yet.
pub async fn turn_end_checks_absence(orch: &Orchestrator, job_id: &str) -> String {
    let header = review_progress_header(orch, job_id).await;
    if orch.turn_end_check_runtime_status(job_id).is_none() {
        if let Err(error) = crate::execution::cache::resolve_job_logical_head(orch, job_id).await {
            return format!(
                "No check results: the node's head could not be resolved ({error}).\n\n{header}"
            );
        }
    }
    header
}

async fn latest_attempt_absence(orch: &Orchestrator, job_id: &str) -> String {
    use cairn_core_base::duration::human_duration;
    if let Some(status) = orch.turn_end_check_runtime_status(job_id) {
        let plan = &status.plan;
        let review_applies = plan.applicable_names.iter().any(|name| {
            plan.checks.get(name).is_some_and(|check| {
                check.when == crate::config::project_settings::CheckWhen::Review
            })
        });
        if !review_applies {
            return "No review checks apply to this tree.".to_string();
        }
    }
    let db = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        Ok(db) => db,
        Err(error) => {
            return format!("No check results: the node's database is unreadable ({error}).");
        }
    };
    match current_turn_end_attempt(&db, job_id).await {
        Ok(Some(attempt)) => {
            let age =
                human_duration(now_unix_ms().saturating_sub(attempt.updated_at.max(0) as u64));
            let reason = attempt
                .reason
                .as_deref()
                .map(|reason| format!(", {reason}"))
                .unwrap_or_default();
            if orch.turn_end_checks_in_flight(job_id) {
                format!(
                    "A turn-end wave is in flight (attempt `{}`, {} {age} ago{reason}); its lanes \
                     appear once it has planned.",
                    attempt.id, attempt.state
                )
            } else {
                format!(
                    "No review wave is active. Last turn-end attempt: {} {age} ago{reason}.",
                    attempt.state
                )
            }
        }
        Ok(None) => "No turn-end wave has run for this node yet.".to_string(),
        Err(error) => format!("No check results: the turn-end attempt is unreadable ({error})."),
    }
}

/// Pure renderer for the `### Systematic checks` section. Returns `None` when the
/// project has no configured checks. Split out so every status renders without a
/// DB or worktree. `cadence` is the waves in flight, which is what separates a
/// lane still to come (`pending`) from one nothing will produce (`absent`).
#[cfg(test)]
pub(crate) fn format_checks_section(
    statuses: &[crate::execution::checks_status::NodeCheckStatus],
    cadence: crate::execution::checks_status::WaveCadence,
) -> Option<String> {
    format_checks_section_under(None, statuses, cadence, None)
}

/// How much of a queued lane's placement account a checks section inlines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacementDetail {
    /// Every lane's account whole: the `/checks` read, which is where the
    /// summaries point.
    Full,
    /// Each lane's [`LaneProgress::summary`], with the node's `/checks` named
    /// as where the full account is read.
    ///
    /// [`LaneProgress::summary`]: crate::execution::checks_status::LaneProgress::summary
    Summary,
}

/// [`format_checks_section`] with a running wave's header line above its lanes.
/// `full_account` is the `/checks` address of a section that summarizes its
/// lanes' placement waits; `None` renders them whole.
fn format_checks_section_under(
    header: Option<&str>,
    statuses: &[crate::execution::checks_status::NodeCheckStatus],
    cadence: crate::execution::checks_status::WaveCadence,
    full_account: Option<&str>,
) -> Option<String> {
    if statuses.is_empty() && header.is_none() {
        return None;
    }
    let mut out = String::from("\n### Systematic checks\n\n");
    if let Some(header) = header {
        out.push_str(header);
        out.push_str("\n\n");
    }
    if statuses.is_empty() {
        out.push_str("No lanes are present in this projection.\n");
    } else {
        push_check_lines(&mut out, statuses, Some(cadence), full_account);
    }
    Some(out)
}

/// The section for a node whose issue has resolved. Always rendered: a retired
/// node's lanes are on record or they are not, and either way the reader is told
/// which, and for which head, rather than that results are still to come.
/// `statuses` is `None` when the recorded lanes could not be read.
fn format_retired_checks_section(
    retired: &crate::execution::checks_status::RetiredNode,
    statuses: Option<&[crate::execution::checks_status::NodeCheckStatus]>,
) -> String {
    let outcome = &retired.outcome;
    let mut out = String::from("\n### Systematic checks\n\n");
    let Some(head) = retired.head() else {
        out.push_str(&format!(
            "This node was {outcome} before any review wave recorded a plan, so no lanes are \
             on record.\n"
        ));
        return out;
    };
    let head = &head[..head.len().min(12)];
    out.push_str(&format!(
        "This node was {outcome}. Its branch is retired, so these are the lanes its last \
         review wave planned for its head, `{head}`, each with what was recorded for it; \
         nothing will run them again.\n\n"
    ));
    match statuses {
        Some([]) => out.push_str("That wave planned no lanes.\n"),
        Some(statuses) => push_check_lines(&mut out, statuses, None, None),
        None => out.push_str("Its recorded lanes could not be read just now.\n"),
    }
    out
}

/// One line per lane, with a failing or running lane's output beneath it. A
/// lane whose verdict has an observation ends its line with that
/// observation's citation.
///
/// The words follow [`crate::execution::checks_status::LaneExistence`], the
/// same states the merge's verdict gate names, so the block a reader sees
/// before merging is the refusal they would get: a lane with no row is
/// `pending` while a wave of its cadence is in flight and `absent` when none
/// is, and a run that ended without a verdict reads as `died` or `breaker`,
/// never as a red. `cadence` is `None` for a retired node, whose rowless lanes
/// will never get a verdict. With `full_account`, an in-flight lane reads as
/// its progress summary, and the section names that address once beneath
/// any lane whose summary left part of its account out.
fn push_check_lines(
    out: &mut String,
    statuses: &[crate::execution::checks_status::NodeCheckStatus],
    cadence: Option<crate::execution::checks_status::WaveCadence>,
    full_account: Option<&str>,
) {
    use crate::execution::checks_status::{
        format_status_annotation, formatted_failure_names, lane_existence, unverified_words,
        LaneExistence, LaneProgress, NodeCheckState,
    };
    let now = now_unix_ms();
    let mut summarized = false;
    let mut progress_line = |progress: &LaneProgress| match full_account {
        Some(_) => {
            let summary = progress.summary(now);
            summarized |= summary != progress.describe(now);
            summary
        }
        None => progress.describe(now),
    };
    for status in statuses {
        let existence = lane_existence(status, cadence.unwrap_or_default());
        match existence {
            Some(LaneExistence::Died { kind })
                if kind == CheckFailureKind::UnknownExecutorName.as_str() =>
            {
                if let Some(annotation) = format_status_annotation(status) {
                    out.push_str(&format!("- ⚠ {}: {annotation}\n", status.name));
                }
                continue;
            }
            Some(LaneExistence::Died { .. }) => {
                let annotation = format_status_annotation(status)
                    .map(|a| format!(" \u{2014} {a}"))
                    .unwrap_or_default();
                out.push_str(&format!(
                    "- \u{2298} {}: died without a verdict{annotation}{}\n",
                    status.name,
                    status.citation_suffix()
                ));
                if let Some(detail) = status
                    .output_tail
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                {
                    out.push_str("\n```\n");
                    out.push_str(detail.trim_end());
                    out.push_str("\n```\n");
                }
                continue;
            }
            Some(LaneExistence::NoSelectableWork) => {
                out.push_str(&format!(
                    "- {}: not applicable: no selectable work for this diff\n",
                    status.name
                ));
                continue;
            }
            Some(LaneExistence::Breaker { after }) => {
                out.push_str(&format!(
                    "- \u{2298} {}: breaker \u{2014} not run after {after} consecutive \
                     infrastructure failures, no verdict\n",
                    status.name
                ));
                continue;
            }
            _ => {}
        }
        match status.state {
            NodeCheckState::Passed => {
                let annotation = format_status_annotation(status)
                    .map(|a| format!(" ({a})"))
                    .unwrap_or_default();
                out.push_str(&format!(
                    "- \u{2713} {}{annotation}{}\n",
                    status.name,
                    status.citation_suffix()
                ));
            }
            NodeCheckState::Unverified => {
                let words = unverified_words(format_status_annotation(status).as_deref());
                out.push_str(&format!(
                    "- ⚠ {}: {words}{}\n",
                    status.name,
                    status.citation_suffix()
                ));
                if let Some(findings) = &status.lint_findings {
                    for line in findings.lines(status.citation.as_deref()) {
                        out.push_str(&format!("  - {line}\n"));
                    }
                }
            }
            NodeCheckState::Failed => {
                let annotation = format_status_annotation(status)
                    .map(|a| format!(" \u{2014} {a}"))
                    .or_else(|| formatted_failure_names(status).map(|n| format!(" \u{2014} {n}")))
                    .unwrap_or_default();
                out.push_str(&format!(
                    "- \u{2717} {}{annotation}{}\n",
                    status.name,
                    status.citation_suffix()
                ));
                if let Some(attribution) = &status.base_attribution {
                    out.push_str(&format!("  - of these, {}\n", attribution.headline()));
                    for line in attribution.line_texts() {
                        out.push_str(&format!("  - {line}\n"));
                    }
                }
                if let Some(detail) = status
                    .output_tail
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                {
                    out.push_str("\n```\n");
                    out.push_str(detail.trim_end());
                    out.push_str("\n```\n");
                }
            }
            NodeCheckState::Running => {
                match &status.progress {
                    Some(progress) => {
                        out.push_str(&format!("- {}: {}\n", status.name, progress_line(progress)))
                    }
                    None => out.push_str(&format!("- {}: _running\u{2026}_\n", status.name)),
                }
                if let Some(tail) = status
                    .output_tail
                    .as_deref()
                    .filter(|t| !t.trim().is_empty())
                {
                    out.push_str("\n```\n");
                    out.push_str(tail.trim_end());
                    out.push_str("\n```\n");
                }
            }
            NodeCheckState::Pending => match (cadence, existence) {
                (None, _) => out.push_str(&format!(
                    "- {}: {}\n",
                    status.name,
                    status.state.settled_label()
                )),
                (Some(_), Some(LaneExistence::Absent)) => out.push_str(&format!(
                    "- {}: absent \u{2014} no lane has run it on this head\n",
                    status.name
                )),
                (Some(_), _) => match &status.progress {
                    Some(progress) => {
                        out.push_str(&format!("- {}: {}\n", status.name, progress_line(progress)))
                    }
                    None => out.push_str(&format!("- {}: pending\n", status.name)),
                },
            },
            NodeCheckState::NotApplicable
                if status.when == crate::config::project_settings::CheckWhen::Handoff.as_str()
                    && status.notice.is_some() =>
            {
                out.push_str(&format!(
                    "- {}: {}\n",
                    status.name,
                    status.notice.as_deref().unwrap_or_default()
                ));
            }
            NodeCheckState::NotApplicable
                if status.when == crate::config::project_settings::CheckWhen::Main.as_str() =>
            {
                out.push_str(&format!(
                    "- {}: main cadence only, not run on this branch\n",
                    status.name
                ));
            }
            NodeCheckState::NotApplicable => {
                out.push_str(&format!("- {}: not applicable\n", status.name));
            }
            NodeCheckState::Unsupported => {
                let notice = status.notice.as_deref().unwrap_or("needs a newer Cairn");
                out.push_str(&format!("- {}: {notice}\n", status.name));
            }
        }
    }
    if let (true, Some(uri)) = (summarized, full_account) {
        out.push_str(&format!(
            "\nPlacement waits are summarized; each lane's full placement account is at {uri}.\n"
        ));
    }
}

/// The node's coordinates resolved from a `job_id` in one query.
pub(crate) struct JobCoords {
    pub(crate) project_id: String,
    pub(crate) repository_path: String,
    pub(crate) branch: String,
    pub(crate) base_branch: Option<String>,
    pub(crate) project_key: String,
    pub(crate) number: i32,
    pub(crate) exec_seq: i32,
    pub(crate) node_segment: String,
    parent_segment: Option<String>,
    is_workflow: bool,
}

/// Whether a cache-filtered turn-end plan set may launch, and the plans if so.
///
/// `Launch` is the ONLY variant that carries plans, and the plan set is the only
/// input to the batch items the cadence submits. That is the point of this type:
/// a cell request cannot be constructed without first going through
/// [`turn_end_launch`], so no future edit can accidentally submit past a skip.
#[derive(Debug, PartialEq, Eq)]
enum TurnEndLaunch {
    /// Submit these plans. Non-empty by construction.
    Launch(Vec<(CheckPlan, String)>),
    /// Run nothing and take no admission.
    Skip(TurnEndSkip),
}

#[derive(Debug, PartialEq, Eq)]
enum TurnEndSkip {
    /// Every applicable check already has a verdict for this exact tree.
    FullyCached,
    /// The node's sealed tree is byte-identical to its base's. Carries the names
    /// that would otherwise have run, for the log.
    TreeMatchesBase(Vec<String>),
}

/// Decide whether a cache-filtered turn-end plan set may take slot admission.
///
/// A node whose sealed tree is byte-identical to its base's changed nothing by
/// construction, so no check run against it could produce a verdict about the
/// node rather than about the base. Such a node runs nothing at all — the point
/// is that it takes NO admission, so the decision has to be made here, above
/// submission, rather than discovered after a slot has already been leased.
///
/// The tree check is evaluated even when uncached plans remain, which is the
/// whole case that matters: a stale base coordinate makes the changed-file gate
/// upstream select real checks for a node that changed nothing (CAIRN-3108).
/// Deciding only on `uncached.is_empty()` is exactly the bug.
///
/// Verdicts already cached for this tree are re-stamped onto the job by the
/// cache-filtering pass that produces `uncached`, so that inheritance has
/// necessarily already happened before this is called: a skipped zero-delta node
/// still renders the base's results rather than an empty checklist. Whatever is
/// left uncovered stays uncovered for InTree — a check that has never run on
/// this tree is the base's business, not this node's. Workspace configuration
/// evolves independently of the code tree, so its uncovered lanes still run.
fn turn_end_launch(
    uncached: Vec<(CheckPlan, String)>,
    tree_matches_base: bool,
    workspace: bool,
) -> TurnEndLaunch {
    if uncached.is_empty() {
        return TurnEndLaunch::Skip(TurnEndSkip::FullyCached);
    }
    // Equal code cannot prove coverage under a separately published configuration.
    if tree_matches_base && !workspace {
        return TurnEndLaunch::Skip(TurnEndSkip::TreeMatchesBase(
            uncached
                .into_iter()
                .map(|(plan, _)| plan.name)
                .collect::<Vec<_>>(),
        ));
    }
    TurnEndLaunch::Launch(uncached)
}

/// Capture the head a review wave judges: the node's own branch, prepared once
/// against its declared integration target. A conflict with the base, and every
/// other refusal, is an outcome of its own that installs nothing, records no
/// verdict, and wakes nobody.
///
/// Once the node has handed off, a carry that would only rebase its unchanged
/// patch onto a newer base is declined: the head its reviewers were told of
/// stays the head judged, and exact-key reuse answers it. A carry that changes
/// the patch, cannot be compared, or conflicts behaves as before handoff.
async fn capture_review_head(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    coords: &JobCoords,
    store: PathBuf,
) -> Result<crate::runs::branch::CapturedRevision, crate::runs::branch::RevisionCaptureError> {
    use crate::runs::branch::{
        capture_revision, resolve_own_branch_revision, BranchRefResolutionError, CapturePurpose,
        RevisionCaptureError,
    };
    let revision = resolve_own_branch_revision(orch, &coords.project_id, &coords.branch, job_id)
        .await
        .map_err(|diagnostic| {
            RevisionCaptureError::Resolution(BranchRefResolutionError::Unresolvable {
                requested: coords.branch.clone(),
                diagnostic,
            })
        })?;
    use crate::orchestrator::base_advance::preparation::CarryPolicy;
    // Unreadable handoff state keeps the pre-handoff behaviour: carry.
    let carry = match crate::orchestrator::lifecycle::job_has_handed_off(db, job_id).await {
        Ok(true) => CarryPolicy::WhenPatchChanges,
        Ok(false) => CarryPolicy::Always,
        Err(error) => {
            log::warn!(
                "turn-end checks for job {}: handoff unreadable ({error}); carrying as \
                     before handoff",
                short_id(job_id)
            );
            CarryPolicy::Always
        }
    };
    capture_revision(
        orch,
        revision,
        store,
        CapturePurpose::ReviewWave {
            job_id: job_id.to_string(),
            carry,
        },
    )
    .await
}

pub(crate) fn checks_uri_for_job(coords: &JobCoords) -> String {
    match (coords.is_workflow, coords.parent_segment.as_deref()) {
        (true, _) => build_node_checks_uri(
            &coords.project_key,
            coords.number,
            coords.exec_seq,
            &coords.node_segment,
        ),
        (false, Some(parent)) => build_task_checks_uri(
            &coords.project_key,
            coords.number,
            coords.exec_seq,
            parent,
            &coords.node_segment,
        ),
        (false, None) => build_node_checks_uri(
            &coords.project_key,
            coords.number,
            coords.exec_seq,
            &coords.node_segment,
        ),
    }
}

/// Resolve the durable project, branch, base anchors, and URI identity for a job.
///
/// `None` is a job that does not exist or has no branch: a branchless job (an
/// action node, for one) has no checks, so it has no coordinates to resolve.
/// `Err` is only a read that failed.
pub(crate) async fn resolve_job_coords(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<JobCoords>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.project_id, p.repo_path, j.branch, j.base_branch,
                            p.key, i.number, e.seq, j.uri_segment,
                            parent.uri_segment, j.agent_config_id
                     FROM jobs j
                     JOIN projects p ON p.id = j.project_id
                     JOIN issues i ON i.id = j.issue_id
                     JOIN executions e ON e.id = j.execution_id
                     LEFT JOIN jobs parent ON j.parent_job_id = parent.id
                     WHERE j.id = ?1 LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let Some(branch) = row.opt_text(2)?.filter(|s| !s.is_empty()) else {
                return Ok(None);
            };
            Ok(Some(JobCoords {
                project_id: row.text(0)?,
                repository_path: row.text(1)?,
                branch,
                base_branch: row.opt_text(3)?.filter(|s| !s.is_empty()),
                project_key: row.text(4)?,
                number: row.i64(5)? as i32,
                exec_seq: row.i64(6)? as i32,
                node_segment: row.opt_text(7)?.unwrap_or_default(),
                parent_segment: row.opt_text(8)?,
                is_workflow: crate::execution::jobs::is_workflow_agent_config(
                    row.opt_text(9)?.as_deref(),
                ),
            }))
        })
    })
    .await
    .map_err(|e| format!("failed to resolve job coords: {e}"))
}

/// The host-readable, job-scoped directory holding ONE live log file per check
/// for a turn-end run. Lives under the app state dir (not the worktree) so it
/// survives worktree teardown for the PR-node render.
fn turn_end_log_dir(orch: &Orchestrator, job_id: &str) -> PathBuf {
    orch.config_dir.join("turn-checks").join(job_id)
}

/// A durability failure belongs to the wave, independently of its verdict.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ReviewDurabilityError {
    pub(crate) member: String,
    pub(crate) step: String,
    pub(crate) error: String,
}

pub(crate) async fn turn_end_durability_errors(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<ReviewDurabilityError>, String> {
    let job = job_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, json_extract(plan_json, '$.durabilityErrors')
                     FROM turn_end_check_attempts WHERE job_id=?1
                     ORDER BY created_at, id",
                    (job.as_str(),),
                )
                .await?;
            let mut failures = Vec::new();
            while let Some(row) = rows.next().await? {
                let attempt = row.text(0)?;
                if let Some(json) = row.opt_text(1)? {
                    let mut wave_failures: Vec<ReviewDurabilityError> = serde_json::from_str(&json)
                        .map_err(|error| {
                            cairn_core_base::storage::DbError::Row(format!(
                                "review wave {attempt} has malformed durability errors: {error}"
                            ))
                        })?;
                    for failure in &mut wave_failures {
                        failure.error = format!("wave {attempt}: {}", failure.error);
                    }
                    failures.extend(wave_failures);
                }
            }
            Ok(failures)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn record_review_durability_error(
    db: &LocalDb,
    job_id: &str,
    attempt_id: &str,
    failure: ReviewDurabilityError,
) -> Result<(), String> {
    let json = serde_json::to_string(&failure).expect("durability error serializes");
    db.execute(
        "UPDATE turn_end_check_attempts
         SET plan_json=json_insert(
             json_set(COALESCE(plan_json, '{}'), '$.durabilityErrors',
                 json(COALESCE(json_extract(plan_json, '$.durabilityErrors'), '[]'))),
             '$.durabilityErrors[#]', json(?1))
         WHERE id=?2 AND job_id=?3",
        (json.as_str(), attempt_id, job_id),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

type ReviewObservationWriter = std::sync::Arc<
    dyn Fn(
            std::sync::Arc<LocalDb>,
            crate::execution::cache::FreshCheckObservationWrite,
        ) -> Result<
            crate::execution::cache::HandleAttachment,
            crate::execution::cache::ObservationWriteError,
        > + Send
        + Sync,
>;
type ReviewLogWriter = std::sync::Arc<dyn Fn(&Path, &str) -> Result<(), String> + Send + Sync>;

/// A detached recorder may retain observations at its original coordinates,
/// but only the newest wave may replace the job's shared log path.
/// `Ok(false)` is a stale recorder, not a persistence failure.
fn guarded_review_log_write(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: &str,
    path: &Path,
    output: &str,
    writer: &ReviewLogWriter,
) -> Result<bool, String> {
    orch.with_current_review_log_generation(job_id, attempt_id, || writer(path, output))
        .transpose()
        .map(|written| written.is_some())
}

/// Independent named operations: failure of either must not prevent the other.
type ReviewFaultWriter = std::sync::Arc<
    dyn Fn(
            std::sync::Arc<LocalDb>,
            String,
            String,
            ReviewDurabilityError,
        ) -> futures_util::future::BoxFuture<'static, Result<(), String>>
        + Send
        + Sync,
>;

struct ReviewPersistenceSteps {
    observation: ReviewObservationWriter,
    log: ReviewLogWriter,
    fact: ReviewFaultWriter,
}

impl Default for ReviewPersistenceSteps {
    fn default() -> Self {
        Self {
            fact: std::sync::Arc::new(|db, job, attempt, failure| {
                Box::pin(async move {
                    record_review_durability_error(&db, &job, &attempt, failure).await
                })
            }),
            observation: std::sync::Arc::new(
                crate::execution::cache::record_fresh_check_observation,
            ),
            log: std::sync::Arc::new(|path, output| {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
                }
                std::fs::write(path, output).map_err(|error| error.to_string())
            }),
        }
    }
}

/// How a member's `not_recorded` reason begins when the task recording its
/// group failed before recording it.
const PERSISTENCE_TASK_FAILED: &str = "review group persistence task failed: ";

struct ReviewGroupRecorder {
    orch: Orchestrator,
    db: std::sync::Arc<LocalDb>,
    project_id: String,
    job_id: String,
    attempt_id: String,
    evaluated: String,
    governing_revision: cairn_config::project_source::ConfigRevision,
    tree_hash: String,
    plans: Vec<(CheckPlan, String)>,
    sealed_coordinates: Vec<crate::execution::cache::SealedCheckCoordinate>,
    infra_scopes: Vec<crate::execution::cache::InfraScopes>,
    tool_use_id: String,
    board: CheckStatusBoard,
    log_dir: PathBuf,
    steps: ReviewPersistenceSteps,
    outcomes: std::sync::Mutex<std::collections::HashMap<usize, CheckOutcome>>,
}

impl ReviewGroupRecorder {
    fn callback(self: &std::sync::Arc<Self>) -> crate::execution::checks::CheckGroupCompletion {
        let recorder = self.clone();
        std::sync::Arc::new(move |results| {
            // Snapshot before yielding. PublicationCoordination is a shared
            // arbitration handle, not an acquired publisher guard.
            let results = results
                .iter()
                .map(|(&index, result)| {
                    let result = match result {
                        Ok(result) => Ok(crate::runs::batches::checks::CheckExecResult {
                            exit_code: result.exit_code,
                            output: result.output.clone(),
                            timed_out: result.timed_out,
                            duration_ms: result.duration_ms,
                            provenance: result.provenance.clone(),
                            publication: result.publication.clone(),
                        }),
                        Err(error) => Err(error.clone()),
                    };
                    (index, result)
                })
                .collect::<crate::execution::checks::CheckGroupResults>();
            let mut indices = results.keys().copied().collect::<Vec<_>>();
            indices.sort_unstable();
            let recorder = recorder.clone();
            let recovery = recorder.clone();
            let recovery_indices = indices.clone();
            // The supervisor owns the worker and recovery across cancellation.
            // Dropping the callback's JoinHandle detaches this supervisor rather
            // than discarding received results or their failure explanation.
            let completion = cairn_common::task::spawn(async move {
                let worker = recorder.clone();
                let worker_indices = indices.clone();
                let task = cairn_common::task::spawn(async move {
                    worker.record(worker_indices, results, true).await;
                });
                if let Err(error) = task.await {
                    recorder
                        .record_completion_failure(&indices, &error.to_string())
                        .await;
                }
            });
            Box::pin(async move {
                if let Err(error) = completion.await {
                    recovery
                        .record_completion_failure(&recovery_indices, &error.to_string())
                        .await;
                }
                recovery.unrecorded(&recovery_indices)
            })
        })
    }

    /// The members of `indices` whose recording failed to persist, so a later
    /// completion may write them again. A member left unrecorded for any other
    /// reason was decided, and offering it again would decide the same.
    fn unrecorded(&self, indices: &[usize]) -> crate::execution::checks::CheckGroupUnrecorded {
        let outcomes = self
            .outcomes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        indices
            .iter()
            .copied()
            .filter(|index| {
                outcomes.get(index).is_none_or(|outcome| {
                    outcome.recorded.is_none()
                        && outcome.not_recorded.as_deref().is_some_and(|reason| {
                            reason.starts_with(crate::execution::checks::OBSERVATION_WRITE_FAILED)
                                || reason.starts_with(PERSISTENCE_TASK_FAILED)
                        })
                })
            })
            .collect()
    }

    fn show_fault(&self, failure: &ReviewDurabilityError) {
        let mut visible = failure.clone();
        visible.error = format!("wave {}: {}", self.attempt_id, visible.error);
        self.orch
            .remember_review_durability_error(&self.job_id, visible.clone());
        self.board.record_durability_error(visible);
        log::error!(target: "cairn::review_durability",
            "review wave {}, member {}, {} persistence: {}",
            self.attempt_id, failure.member, failure.step, failure.error);
    }

    async fn record_fault(&self, failure: ReviewDurabilityError) {
        self.show_fault(&failure);
        self.persist_fault(failure).await;
    }

    fn start_fault(
        self: &std::sync::Arc<Self>,
        failure: ReviewDurabilityError,
    ) -> (String, tokio::task::JoinHandle<()>) {
        self.show_fault(&failure);
        let member = failure.member.clone();
        let recorder = self.clone();
        // The fact write remains owned even if a later member panics. It must
        // not block the independent observation or log operation.
        (
            member,
            cairn_common::task::spawn(async move { recorder.persist_fault(failure).await }),
        )
    }

    async fn persist_fault(&self, failure: ReviewDurabilityError) {
        let fact_error = (self.steps.fact)(
            self.db.clone(),
            self.job_id.clone(),
            self.attempt_id.clone(),
            failure.clone(),
        )
        .await
        .err();
        if let Some(error) = fact_error {
            let fact_failure = ReviewDurabilityError {
                member: failure.member.clone(),
                step: "fact".into(),
                error: format!("wave {}: {error}", self.attempt_id),
            };
            self.orch
                .remember_review_durability_error(&self.job_id, fact_failure.clone());
            self.board.record_durability_error(fact_failure);
            log::error!(target: "cairn::review_durability",
                "review wave {}, member {}, fact persistence: {}",
                self.attempt_id, failure.member, error);
        }
    }

    async fn record_completion_failure(&self, indices: &[usize], error: &str) {
        for &index in indices {
            if self
                .outcomes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains_key(&index)
            {
                continue;
            }
            let member = self.plans[index].0.name.clone();
            self.record_fault(ReviewDurabilityError {
                member: member.clone(),
                step: "completion".into(),
                error: error.into(),
            })
            .await;
            let reason = format!("{PERSISTENCE_TASK_FAILED}{error}");
            self.board
                .transition(index, "unverified", Some(reason.clone()));
            // A coordinator failure is never a verdict about the evaluated tree.
            // Do not overwrite any observation the worker committed before failing.
            self.outcomes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .entry(index)
                .or_insert(CheckOutcome {
                    left_running: None,
                    consumer_guard: None,
                    cancelled: None,
                    name: member,
                    passed: false,
                    exit_code: None,
                    failure_kind: Some(CheckFailureKind::Infrastructure),
                    parsed: None,
                    output_tail: reason.clone(),
                    cached: false,
                    duration_ms: 0,
                    suppressed_after: None,
                    recorded: None,
                    not_recorded: Some(reason),
                });
        }
        self.orch.invalidate_project_check_results(&self.project_id);
    }

    async fn record(
        self: &std::sync::Arc<Self>,
        indices: Vec<usize>,
        results: crate::execution::checks::CheckGroupResults,
        received: bool,
    ) {
        let received_members = results.len();
        let mut fault_tasks = Vec::new();
        let mut written_logs = 0;
        // Logs do not depend on observation acceptance. Retain diagnostic text
        // for infrastructure/stopped results as well as successful processes.
        for (&index, result) in &results {
            let name = &self.plans[index].0.name;
            let output = match result {
                Ok(result) => result.output.clone(),
                Err(crate::execution::checks::CheckExecutionFailure::Substrate(failure)) => {
                    failure.diagnostic().to_string()
                }
                Err(
                    crate::execution::checks::CheckExecutionFailure::Process(error)
                    | crate::execution::checks::CheckExecutionFailure::UnknownExecutorName(error),
                ) => error.clone(),
                Err(error) => format!("{error:?}"),
            };
            let path = self
                .log_dir
                .join(format!("{}.log", sanitize_log_name(name)));
            match guarded_review_log_write(
                &self.orch,
                &self.job_id,
                &self.attempt_id,
                &path,
                &output,
                &self.steps.log,
            ) {
                Ok(true) => written_logs += 1,
                Ok(false) => {}
                Err(error) => fault_tasks.push(self.start_fault(ReviewDurabilityError {
                    member: name.clone(),
                    step: "log".into(),
                    error,
                })),
            }
        }
        let results = std::sync::Mutex::new(results);
        let mut outcomes = Vec::new();
        for &member_index in &indices {
            let mut completed = crate::execution::checks::run_planned_checks_selected(
                self.db.clone(),
                &self.project_id,
                crate::execution::checks::CheckRunCommit {
                    evaluated: &self.evaluated,
                    governing_revision: &self.governing_revision,
                },
                &self.tree_hash,
                &self.job_id,
                &self.plans,
                &self.sealed_coordinates,
                &self.infra_scopes,
                &self.tool_use_id,
                &CheckProducer::new(CheckConsumer::TurnEnd, &self.attempt_id),
                CheckExecMode::Shared,
                Some(&self.orch),
                Some(self.board.clone()),
                TURN_END_EFFECTIVE_ENV,
                received,
                Some(&[member_index]),
                self.steps.observation.as_ref(),
                |index, _, _| {
                    let result = results.lock().unwrap().remove(&index).unwrap_or_else(|| {
                        Err(crate::execution::checks::CheckExecutionFailure::substrate(
                            crate::execution::checks::SubstrateFailureShape::Result,
                            format!("missing review batch outcome for plan index {index}"),
                        ))
                    });
                    std::future::ready(result)
                },
                |_| {},
            )
            .await;
            let outcome = completed
                .pop()
                .expect("one selected member resolves one outcome");
            // Publish each canonical outcome before beginning the next member.
            // A later member's writer can panic after this observation is durable.
            self.outcomes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(member_index, outcome.clone());
            if let Some(error) = outcome.not_recorded.as_deref().and_then(|reason| {
                reason.strip_prefix(crate::execution::checks::OBSERVATION_WRITE_FAILED)
            }) {
                fault_tasks.push(self.start_fault(ReviewDurabilityError {
                    member: outcome.name.clone(),
                    step: "observation".into(),
                    error: error.into(),
                }));
            }
            outcomes.push(outcome);
        }
        let failed_steps = fault_tasks.len();
        for (member, task) in fault_tasks {
            if let Err(error) = task.await {
                let failure = ReviewDurabilityError {
                    member,
                    step: "fact".into(),
                    error: format!("fact persistence worker failed: {error}"),
                };
                self.show_fault(&failure);
            }
        }
        if received {
            let members = outcomes
                .iter()
                .map(|outcome| outcome.name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            let observations = outcomes
                .iter()
                .filter_map(|outcome| {
                    outcome
                        .recorded
                        .as_ref()
                        .map(|recorded| format!("{}={}", outcome.name, recorded.id))
                })
                .collect::<Vec<_>>()
                .join(", ");
            log::info!(target: "cairn::review_durability",
                "review wave {} for job {} at {}: group recording complete; members=[{}]; observations=[{}]; logs_written={}/{}; failed_steps={}",
                self.attempt_id, self.job_id, self.evaluated, members, observations,
                written_logs, received_members, failed_steps);
        }
        // Recorded verdicts are reusable by any job in the project at the same
        // inputs, so the change is the project's, not only this wave's job.
        self.orch.invalidate_project_check_results(&self.project_id);
        let _ = self.orch.services.emitter.emit(
            "db-change",
            crate::notify::check_result_cache_db_change("update", None, Some(&self.project_id)),
        );
    }
}

/// Each completed member has its own retained, host-readable output file.
fn turn_end_log_path(orch: &Orchestrator, job_id: &str, check_name: &str) -> PathBuf {
    turn_end_log_dir(orch, job_id).join(format!("{}.log", sanitize_log_name(check_name)))
}

/// Slugify a check name into a filesystem-safe log filename stem: any character
/// outside `[A-Za-z0-9._-]` becomes `_`. Real check names are already slugs, so
/// this only guards against pathological config.
fn sanitize_log_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Keep the preceding wave's evidence until a completed member replaces its
/// own log. Running state comes from the board, never from file existence.
fn prepare_log_dir(dir: &Path) {
    if let Err(error) = std::fs::create_dir_all(dir) {
        log::warn!(
            "could not prepare review log directory {}: {error}",
            dir.display()
        );
    }
}

/// Last `max_chars` chars of a single check's log file, or `None` when it is
/// missing or empty. Whether a lane is running is not read from here: the
/// wave's status board says that, and a running lane's file is written only
/// when its placement group completes.
pub(crate) fn read_turn_end_log_tail(
    orch: &Orchestrator,
    job_id: &str,
    check_name: &str,
) -> Option<String> {
    read_log_tail(&turn_end_log_path(orch, job_id, check_name), LOG_TAIL_CHARS)
}

/// Last `max_chars` chars of a log file at `path`, or `None` when it is missing or
/// blank. Reads only enough bytes from the end to hold that many UTF-8 characters,
/// so polling a multi-megabyte cargo or vitest log stays constant-cost.
///
/// Split from [`read_turn_end_log_tail`] so the missing/empty-vs-content boundary
/// and large-file behavior are unit-testable without an [`Orchestrator`].
fn read_log_tail(path: &Path, max_chars: usize) -> Option<String> {
    if max_chars == 0 {
        return None;
    }
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let max_bytes = max_chars.saturating_mul(4) as u64;
    let start = len.saturating_sub(max_bytes);
    file.seek(SeekFrom::Start(start)).ok()?;

    let mut bytes = Vec::with_capacity((len - start) as usize);
    file.read_to_end(&mut bytes).ok()?;
    // A concurrent writer can leave the sampled suffix on a partial UTF-8 code
    // point. Lossy decoding preserves the useful tail instead of dropping the
    // whole update; the next poll replaces any transient replacement character.
    let content = String::from_utf8_lossy(&bytes);
    let trimmed = content.trim_end();
    if trimmed.is_empty() {
        return None;
    }
    Some(tail(trimmed, max_chars))
}

/// Last `max_chars` characters of `s`, on a char boundary.
fn tail(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    s.chars().skip(count - max_chars).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::checks_status::{NodeCheckState, NodeCheckStatus};
    use cairn_common::executor_protocol::{
        ActiveCellRequest, CellCheckoutKind, CellCommandClass, CellOccupancy, CellOwnerRef,
        CellResidency, OwnerDeathPolicy, PersistentCellLifecycle, PersistentCellState,
        QueuedCellRequest, RepositoryLocator, ResidencyFootprint, ResidencyHolder, ResidencyPhase,
        ResourceReservation,
    };
    use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};

    /// Warmth is judged by what a lane compiled, not by its slot's label: a
    /// lane labelled warm that rebuilt dependencies missed, and so did one
    /// the executor ran cold.
    #[test]
    fn the_budget_line_names_a_placement_miss_by_what_the_lane_compiled() {
        let pass = |units: u64, local: Option<u64>, crates: &[&str]| {
            serde_json::json!({
                "name": "clippy", "wallMs": 1, "compileMs": 1, "testMs": 0,
                "compiledUnits": units, "localUnits": local, "compiledCrates": crates,
            })
        };
        let passes = |passes: Vec<serde_json::Value>| serde_json::Value::Array(passes).to_string();
        // A workspace crate whose build script reran prints `Compiling` and
        // `Checking`: three local lines, two names, no dependency work. The
        // runner's own timeline counts it this way (lane-phases.test.ts).
        assert_eq!(
            dependency_units_compiled(&passes(vec![pass(
                3,
                Some(3),
                &["cairn-core", "cairn-exec"]
            )])),
            Some(0),
            "a workspace-only rebuild is never a miss"
        );
        assert_eq!(
            dependency_units_compiled(&passes(vec![
                pass(180, Some(1), &["cairn-core"]),
                pass(0, Some(0), &[]),
            ])),
            Some(179)
        );
        assert_eq!(
            dependency_units_compiled(&passes(vec![pass(180, None, &["cairn-core"])])),
            None,
            "a pass that did not count its local lines says nothing"
        );
        assert_eq!(dependency_units_compiled("[]"), None);
    }

    /// The attempt row carries the wave's timing from submission to finish,
    /// and the header reads it back only once the wave has finished.
    #[tokio::test]
    async fn a_wave_records_its_submission_and_finish_on_its_attempt() {
        let orch = launchability_orchestrator("active", "complete").await;
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
             VALUES('timed-wave','j-1','submitted',1,1);
             UPDATE jobs SET turn_end_check_attempt_id='timed-wave' WHERE id='j-1';",
        )
        .await
        .unwrap();
        record_wave_submission(&db, "j-1", "timed-wave", 41_000, 1_000_000, Some(120_000)).await;
        assert_eq!(
            recorded_wave_timing(&db, "j-1").await,
            None,
            "a wave still running has no wall to report"
        );
        record_wave_finish(&db, "j-1", "timed-wave", 1_143_000, &["absent-row".into()]).await;
        let timing = recorded_wave_timing(&db, "j-1").await.unwrap();
        assert_eq!(
            (
                timing.settle_ms,
                timing.submitted_at_ms,
                timing.finished_at_ms,
                timing.budget_ms
            ),
            (Some(41_000), 1_000_000, 1_143_000, Some(120_000))
        );
        assert!(
            timing.lanes.is_empty(),
            "an id with no row contributes no lane"
        );
    }

    /// A wave that could not be prepared seals no commit, so the settled-head
    /// reading names nothing for it. The conflict it recorded is what the
    /// handoff edge reads instead, and only while that wave is the current one.
    #[tokio::test]
    async fn a_conflicting_wave_names_its_conflict_and_no_sealed_head() {
        let orch = launchability_orchestrator("active", "complete").await;
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,created_at,updated_at)
             VALUES('conflicted','j-1','conflicts_with_base','Conflicts with base: ...',1,1);
             UPDATE jobs SET turn_end_check_attempt_id='conflicted' WHERE id='j-1';",
        )
        .await
        .unwrap();
        let conflict = WaveConflict {
            head: "e19aaa2f9b5487122fb1".into(),
            base_branch: "main".into(),
            base: "43a201093337308ff876".into(),
            paths: vec!["src-tauri/os/cairn-workspace-hack/Cargo.toml".into()],
        };
        record_wave_conflict(&db, "j-1", "conflicted", &conflict).await;
        assert_eq!(
            settled_wave_head(&db, "j-1").await.unwrap(),
            None,
            "a wave that never planned a head names none"
        );
        assert_eq!(conflicted_wave(&db, "j-1").await.unwrap(), Some(conflict));

        db.execute_script(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
             VALUES('next','j-1','requested',2,2);
             UPDATE jobs SET turn_end_check_attempt_id='next' WHERE id='j-1';",
        )
        .await
        .unwrap();
        assert_eq!(
            conflicted_wave(&db, "j-1").await.unwrap(),
            None,
            "a newer wave replaces the conflict it recorded"
        );
    }

    fn cell_held_by(holder: ResidencyHolder, phase: ResidencyPhase) -> PersistentCellState {
        PersistentCellState {
            observed_head: None,
            size_bytes: 0,
            class_completions: Vec::new(),
            executor_id: "executor".into(),
            executor_display_name: None,
            project_id: "p".into(),
            cell_id: "cell-1".into(),
            path: "/cell".into(),
            workspace_name: "workspace".into(),
            repository: "/repo".into(),
            checkout_kind: CellCheckoutKind::default(),
            git_common_dir: None,
            authority_path: String::new(),
            lifecycle: PersistentCellLifecycle::Idle,
            cell_epoch: 1,
            last_sealed_commit: None,
            last_distance: None,
            quarantine_reason: None,
            last_used_unix_ms: 0,
            last_affinity_key: None,
            preparation_fingerprint: None,
            residency: Some(CellResidency {
                dev_setup_memory_bytes: 0,
                shared_memory_acquisitions: Vec::new(),
                retirement: None,
                holder,
                repository: RepositoryLocator::ColocatedPath {
                    project_id: "p".into(),
                    repository_id: "p".into(),
                    absolute_path: "/repo".into(),
                },
                owner_ref: None,
                selector: None,
                incarnation_id: "inc".into(),
                current_base_commit: "base".into(),
                phase,
                last_heartbeat_unix_ms: 0,
                reclaim_deadline_unix_ms: 0,
                death_policy: OwnerDeathPolicy {
                    heartbeat_timeout_ms: 1_000,
                    reclaim_grace_ms: 1_000,
                },
                footprint: ResidencyFootprint::default(),
                state_revision: 1,
                events: Vec::new(),
            }),
            occupancy: CellOccupancy::default(),
            seeded_from: None,
            sticky_until_unix_ms: None,
        }
    }

    fn active_command(
        job: Option<&str>,
        owner_job: Option<&str>,
        command: &str,
    ) -> ActiveCellRequest {
        ActiveCellRequest {
            executor_id: "executor".into(),
            request_id: format!("request-{command}"),
            attempt_id: "attempt".into(),
            command: command.into(),
            command_class: CellCommandClass::default(),
            owner: owner_job.map(|job| CellOwnerRef {
                project_id: "p".into(),
                project_key: None,
                issue_number: None,
                job_id: Some(job.into()),
                execution_seq: None,
                node_kind: None,
            }),
            priority: CellPriority::AgentInteractive,
            requesting_job_id: job.map(str::to_string),
            affinity_key: None,
            queued_at_unix_ms: 0,
            started_at_unix_ms: Some(1),
            stage: None,
            resource_reservation: ResourceReservation::default(),
            learned_estimate: None,
            subscriber_count: 1,
        }
    }

    fn queued_command(job: Option<&str>, command: &str) -> QueuedCellRequest {
        QueuedCellRequest {
            admission_kind: CellAdmissionKind::default(),
            executor_id: "executor".into(),
            request_id: format!("request-{command}"),
            attempt_id: "attempt".into(),
            project_id: "p".into(),
            command: command.into(),
            command_class: CellCommandClass::default(),
            owner: None,
            priority: CellPriority::AgentInteractive,
            effective_priority: None,
            requesting_job_id: job.map(str::to_string),
            affinity_key: None,
            command_resource_identity: None,
            queued_at_unix_ms: 0,
            resource_reservation: ResourceReservation::default(),
            learned_estimate: None,
            subscriber_count: 1,
            substrate_hold: None,
            placement: None,
        }
    }

    fn cell_running(command: ActiveCellRequest) -> PersistentCellState {
        let mut cell = cell_held_by(
            ResidencyHolder::Job {
                job_id: "j-1".into(),
            },
            ResidencyPhase::Active,
        );
        cell.occupancy = CellOccupancy {
            command: Some(command),
            ..CellOccupancy::default()
        };
        cell
    }

    fn branch_jobs(ids: &[&str]) -> BTreeSet<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    /// The wave yields to work the node itself is running, whoever on the branch
    /// submitted it and whether it is running or still queued behind admission.
    #[test]
    fn a_nodes_own_running_and_queued_work_both_count_as_busy() {
        let jobs = branch_jobs(&["j-1", "j-task"]);
        let running = cairn_common::executor_protocol::FleetSnapshot {
            cells: vec![cell_running(active_command(
                Some("j-1"),
                None,
                "cargo test --workspace",
            ))],
            ..Default::default()
        };
        assert_eq!(
            node_work_in_flight(&running, &jobs),
            Some(NodeWorkInFlight {
                requests: 1,
                command: "cargo test --workspace".into()
            })
        );

        let queued = cairn_common::executor_protocol::FleetSnapshot {
            queued_requests: vec![queued_command(Some("j-task"), "bun run test:frontend")],
            ..Default::default()
        };
        assert_eq!(
            node_work_in_flight(&queued, &jobs).map(|work| work.requests),
            Some(1),
            "a request holding a place in an admission queue is about to be a running command"
        );

        let owner_only = cairn_common::executor_protocol::FleetSnapshot {
            cells: vec![cell_running(active_command(
                None,
                Some("j-1"),
                "cargo build",
            ))],
            ..Default::default()
        };
        assert_eq!(
            node_work_in_flight(&owner_only, &jobs).map(|work| work.requests),
            Some(1),
            "different submitters populate different ownership fields; either one is the node's"
        );
    }

    /// Deferring to somebody else's work would park a wave on a node that is
    /// idle, which is the one state it should be running in.
    #[test]
    fn another_nodes_work_never_defers_this_wave() {
        let snapshot = cairn_common::executor_protocol::FleetSnapshot {
            cells: vec![cell_running(active_command(
                Some("j-elsewhere"),
                None,
                "cargo test",
            ))],
            queued_requests: vec![queued_command(None, "main-health")],
            ..Default::default()
        };
        assert_eq!(node_work_in_flight(&snapshot, &branch_jobs(&["j-1"])), None);
    }

    /// A verdict landing while the wave waited is the reuse the deferral exists
    /// to reach. A lane holding one must not be submitted again — and must keep
    /// its index, because that is how the engine matches batch results back to
    /// plans.
    #[test]
    fn a_lane_answered_while_the_wave_waited_is_not_submitted_again() {
        let lanes = vec![uncached_plan("rust-tests"), uncached_plan("rust-lint")];
        assert_eq!(lanes_to_submit(&lanes, |_, _| false), vec![0, 1]);
        assert_eq!(
            lanes_to_submit(&lanes, |_, input_hash| input_hash == "input-rust-tests"),
            vec![1],
            "the surviving lane keeps its position in the plan set"
        );
        assert!(
            lanes_to_submit(&lanes, |_, _| true).is_empty(),
            "a fully answered set takes no admission at all"
        );
    }

    fn busy() -> Option<NodeWorkInFlight> {
        Some(NodeWorkInFlight {
            requests: 1,
            command: "cargo test".into(),
        })
    }

    /// The node never goes quiet and its branch advances every four minutes,
    /// withdrawing whichever wave is deferring. Each successor inherits the
    /// job's wait instead of starting its own, so one of them takes admission
    /// within the ceiling plus one poll, on the head the branch is at then.
    #[tokio::test(start_paused = true)]
    async fn a_busy_node_whose_branch_keeps_advancing_still_gets_its_review() {
        use crate::orchestrator::TurnEndCancelReason;
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        const ADVANCE_EVERY: Duration = Duration::from_secs(4 * 60);
        let deferrals = ReviewDeferrals::default();
        // The branch's head, and the wave currently deferring on it.
        let branch: Arc<Mutex<(u32, Option<TurnEndCancel>)>> = Arc::default();
        let advancer = {
            let branch = branch.clone();
            cairn_common::task::spawn(async move {
                loop {
                    tokio::time::sleep(ADVANCE_EVERY).await;
                    let mut branch = branch.lock().unwrap();
                    branch.0 += 1;
                    if let Some(wave) = branch.1.take() {
                        wave.cancel(TurnEndCancelReason::BranchAdvanced);
                    }
                }
            })
        };

        let started = tokio::time::Instant::now();
        let mut withdrawals = 0;
        let admitted_head = loop {
            let cancel = TurnEndCancel::default();
            let head = {
                let mut branch = branch.lock().unwrap();
                branch.1 = Some(cancel.clone());
                branch.0
            };
            match settle_wave(
                &deferrals,
                "j-busy",
                &cancel,
                || async { busy() },
                |_, _| {},
            )
            .await
            {
                WaveSettle::Proceed => break head,
                WaveSettle::Cancelled { reason, .. } => {
                    assert_eq!(reason, TurnEndCancelReason::BranchAdvanced);
                    withdrawals += 1;
                }
            }
        };
        let waited = started.elapsed();
        let newest = branch.lock().unwrap().0;
        advancer.abort();

        assert_eq!(
            withdrawals, 2,
            "the advances at 4 and 8 minutes each withdrew a deferring wave"
        );
        assert!(
            waited <= Duration::from_millis(WAVE_SETTLE_CEILING_MS + WAVE_SETTLE_POLL_MS),
            "a wave reaches admission within the ceiling plus one poll, not {waited:?}"
        );
        assert_eq!(
            admitted_head, newest,
            "the admitted wave is on the newest head"
        );
        assert_eq!(
            deferrals.unreviewed_for("j-busy"),
            None,
            "admission closes the job's deferral"
        );
    }

    /// A quiet node is admitted at once and records nothing, even when an
    /// earlier wave left the job with a deferral open: going quiet answers it.
    #[tokio::test(start_paused = true)]
    async fn a_quiet_node_is_admitted_at_once() {
        let deferrals = ReviewDeferrals::default();
        let mut recorded = Vec::new();
        let started = tokio::time::Instant::now();
        let settle = settle_wave(
            &deferrals,
            "j-quiet",
            &TurnEndCancel::default(),
            || async { None },
            |state, _| recorded.push(state.to_string()),
        )
        .await;
        assert_eq!(settle, WaveSettle::Proceed);
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
        assert!(
            recorded.is_empty(),
            "a wave that never waited records no deferral"
        );
        assert_eq!(deferrals.unreviewed_for("j-quiet"), None);

        deferrals.open("j-quiet");
        tokio::time::advance(std::time::Duration::from_secs(60)).await;
        let settle = settle_wave(
            &deferrals,
            "j-quiet",
            &TurnEndCancel::default(),
            || async { None },
            |_, _| {},
        )
        .await;
        assert_eq!(settle, WaveSettle::Proceed);
        assert_eq!(
            deferrals.unreviewed_for("j-quiet"),
            None,
            "admission closes an inherited deferral"
        );
    }

    /// A wave whose head went stale is never admitted on it, even past the
    /// ceiling, and keeps the job's wait open for the successor that plans the
    /// newest head. Any other cancellation owes no successor and closes it.
    #[tokio::test(start_paused = true)]
    async fn a_stale_wave_is_withdrawn_and_hands_its_wait_on() {
        use crate::orchestrator::TurnEndCancelReason;
        let deferrals = ReviewDeferrals::default();
        deferrals.open("j-stale");
        tokio::time::advance(std::time::Duration::from_millis(WAVE_SETTLE_CEILING_MS * 2)).await;

        let stale = TurnEndCancel::default();
        stale.cancel(TurnEndCancelReason::BranchAdvanced);
        let settle = settle_wave(
            &deferrals,
            "j-stale",
            &stale,
            || async { busy() },
            |_, _| {},
        )
        .await;
        assert!(matches!(
            settle,
            WaveSettle::Cancelled {
                reason: TurnEndCancelReason::BranchAdvanced,
                ..
            }
        ));
        assert!(
            deferrals.unreviewed_for("j-stale").is_some(),
            "the successor inherits the wait"
        );

        let successor = settle_wave(
            &deferrals,
            "j-stale",
            &TurnEndCancel::default(),
            || async { busy() },
            |_, _| {},
        )
        .await;
        assert_eq!(
            successor,
            WaveSettle::Proceed,
            "past the ceiling the successor takes admission without waiting"
        );

        deferrals.open("j-stale");
        let resolved = TurnEndCancel::default();
        resolved.cancel(TurnEndCancelReason::IssueResolved);
        settle_wave(
            &deferrals,
            "j-stale",
            &resolved,
            || async { busy() },
            |_, _| {},
        )
        .await;
        assert_eq!(
            deferrals.unreviewed_for("j-stale"),
            None,
            "a resolved issue owes no review, so nothing is left deferring"
        );
    }

    #[tokio::test]
    async fn compile_hold_settlement_reservation_survives_a_busy_review_slot() {
        use crate::execution::checks_base_compile::store;
        let orch = launchability_orchestrator("active", "complete").await;
        let db = &orch.db.local;
        let job = "j-1";
        let prior = request_turn_end_attempt(&orch, job).unwrap();
        let busy = orch.try_begin_turn_end_checks(job, &prior).ok().unwrap();
        transition_turn_end_attempt(&orch, job, &prior, "claimed", None).unwrap();

        let hold = store::HoldKey {
            job_id: job.into(),
            sealed_commit: "old-head".into(),
            attempt_id: prior.clone(),
            check_name: "rust-tests".into(),
        };
        let evidence = store::HoldEvidence {
            project_id: "p".into(),
            input_hash: "input".into(),
            origin: store::HoldOrigin::Admission,
            merge_base: "old-base".into(),
            observed_commit: "old-base".into(),
            fingerprint_json: "{}".into(),
            observation_id: "observation".into(),
            observation_uri: "cairn://p/proj/check-observations/335020".into(),
            incident_uri: None,
        };
        let now = chrono::Utc::now().timestamp_millis();
        assert!(store::settle(db, hold.clone(), evidence.clone(), now)
            .await
            .unwrap());
        let keys = [hold.clone()];
        store::request_rearm(db, &keys, "new-head", "new-base", "base repaired", now)
            .await
            .unwrap();
        let successor = request_recovery_attempt(&orch, job).unwrap().unwrap();
        assert!(orch.try_begin_turn_end_checks(job, &successor).is_err());
        transition_turn_end_attempt(&orch, job, &successor, "superseded", None).unwrap();
        assert_eq!(
            request_recovery_attempt(&orch, job).unwrap().as_deref(),
            Some(successor.as_str())
        );

        assert!(db
            .query_opt_text(
                "SELECT state FROM turn_end_check_attempts WHERE id=?1",
                (successor,),
            )
            .await
            .unwrap()
            .is_none());
        // The already-running ordinary wave reaches the reserved head and
        // holds one lane again. Settling it replaces the older obligation
        // without erasing the hold on the tree it actually evaluated.
        db.execute(
            "UPDATE turn_end_check_attempts SET sealed_commit='new-head' WHERE id=?1",
            (prior.as_str(),),
        )
        .await
        .unwrap();
        let current = store::HoldKey {
            sealed_commit: "new-head".into(),
            check_name: "rust-lint".into(),
            ..hold
        };
        assert!(store::settle(db, current.clone(), evidence, now)
            .await
            .unwrap());
        transition_turn_end_attempt(&orch, job, &prior, "completed", None).unwrap();
        assert!(store::pending_rearms(db, None).await.unwrap().is_empty());
        assert_eq!(
            store::held_for_head(db, job, "new-head").await.unwrap()[0].key,
            current
        );
        drop(busy);
    }

    async fn launchability_orchestrator(issue_status: &str, job_status: &str) -> Orchestrator {
        let db = cairn_core_base::storage::migrated_test_db("turn-end-launchability.db").await;
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',4873,'I','{issue_status}','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('j-1','p','i','e','{job_status}','builder','builder',1,1);"
        ))
        .await
        .unwrap();
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
        );
        let db_state = std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(db),
            search,
        ));
        let services = std::sync::Arc::new(
            cairn_core_base::services::testing::TestServicesBuilder::new().build(),
        );
        crate::orchestrator::OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// Diagnostic persistence cannot delay cancellation or consume the successor
    /// owed when a superseded wave releases, even for a sibling not yet recorded.
    #[tokio::test]
    async fn branch_advance_evidence_wait_cannot_delay_shared_cancellation_or_successors() {
        use crate::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
        use crate::orchestrator::base_advance::ReplayComparison;

        for advance in [
            BranchAdvance::Commit,
            BranchAdvance::BaseReplay {
                comparison: ReplayComparison::Changed,
            },
        ] {
            let orch = launchability_orchestrator("active", "complete").await;
            let db = &orch.db.local;
            db.execute_script(
                "UPDATE jobs SET branch='shared' WHERE id='j-1';
                 INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
                 VALUES('j-2','p','i','e','complete','task','task','shared',1,1);",
            ).await.unwrap();
            let first = request_turn_end_attempt(&orch, "j-1").unwrap();
            let first_slot = orch.try_begin_turn_end_checks("j-1", &first).unwrap();
            transition_turn_end_attempt(&orch, "j-1", &first, "claimed", None).unwrap();
            let sibling = request_turn_end_attempt(&orch, "j-2").unwrap();
            let sibling_slot = orch.try_begin_turn_end_checks("j-2", &sibling).unwrap();
            transition_turn_end_attempt(&orch, "j-2", &sibling, "claimed", None).unwrap();

            // The owner is always the first item from jobs_sharing_branch.
            let pause = branch_advance_pause::hold(&first);
            let expected = advance.describe();
            let mut advancing =
                Box::pin(cancel_stale_review_on_branch_advance(&orch, "j-1", advance));
            tokio::select! {
                _ = pause.entered() => {}
                _ = &mut advancing => panic!("advance completed without reaching its evidence pause"),
            }
            assert_eq!(
                first_slot.cancel().cancel_reason(),
                Some(TurnEndCancelReason::BranchAdvanced)
            );
            assert_eq!(
                sibling_slot.cancel().cancel_reason(),
                Some(TurnEndCancelReason::BranchAdvanced)
            );

            // Finish both waves while the first evidence write is still blocked.
            // These fixtures have no PR topology: an owed successor creates an
            // attempt then skips it, providing an observable arm without fleet work.
            first_slot
                .finish("completed", "finished during evidence wait")
                .await;
            sibling_slot
                .finish("completed", "finished during evidence wait")
                .await;
            let next_first = current_turn_end_attempt(db, "j-1").await.unwrap().unwrap();
            let next_sibling = current_turn_end_attempt(db, "j-2").await.unwrap().unwrap();
            assert_ne!(
                next_first.id, first,
                "release must arm the owner's successor"
            );
            assert_ne!(
                next_sibling.id, sibling,
                "release must arm the sibling's successor"
            );
            assert_eq!(next_first.state, "skipped");
            assert_eq!(next_sibling.state, "skipped");

            drop(pause);
            advancing.await;
            for (old, next) in [(&first, &next_first.id), (&sibling, &next_sibling.id)] {
                let reason = db.query_text(
                    "SELECT reason FROM turn_end_check_attempts WHERE id=?1 AND state='completed'",
                    (old.clone(),),
                ).await.unwrap().unwrap();
                assert!(reason.contains(&expected), "{reason}");
                let successor_reason = db
                    .query_text(
                        "SELECT reason FROM turn_end_check_attempts WHERE id=?1",
                        (next.clone(),),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    !successor_reason.contains("Branch advance:"),
                    "{successor_reason}"
                );
            }
        }
    }

    /// Sharing waves retain evidence before and after planning, through later
    /// lifecycle transitions; a kept wave never claims to answer the new head.
    #[tokio::test]
    async fn branch_advance_evidence_survives_transitions_and_renders_distinctly() {
        use crate::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
        use crate::orchestrator::base_advance::ReplayComparison;
        for (advance, expected, withdraws) in [
            (
                BranchAdvance::MergePreserved,
                "replay: merge mode, own patch kept by construction",
                false,
            ),
            (
                BranchAdvance::BaseReplay {
                    comparison: ReplayComparison::Unchanged,
                },
                "replay: comparison unchanged",
                false,
            ),
            (
                BranchAdvance::BaseReplay {
                    comparison: ReplayComparison::Unreadable {
                        reason: "comparison budget exhausted".into(),
                    },
                },
                "replay: comparison unreadable (comparison budget exhausted)",
                false,
            ),
        ] {
            let orch = launchability_orchestrator("active", "complete").await;
            let db = &orch.db.local;
            db.execute_script(
                "UPDATE jobs SET branch='shared' WHERE id='j-1';
                 INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
                 VALUES('j-2','p','i','e','complete','task','task','shared',1,1);",
            ).await.unwrap();
            let attempt = request_turn_end_attempt(&orch, "j-1").unwrap();
            let slot = orch.try_begin_turn_end_checks("j-1", &attempt).unwrap();
            transition_turn_end_attempt(&orch, "j-1", &attempt, "claimed", None).unwrap();
            let other = request_turn_end_attempt(&orch, "j-2").unwrap();
            let other_slot = orch.try_begin_turn_end_checks("j-2", &other).unwrap();
            transition_turn_end_attempt(&orch, "j-2", &other, "claimed", None).unwrap();
            cancel_stale_review_on_branch_advance(&orch, "j-2", advance).await;
            for (job, id, wave) in [
                ("j-1", &attempt, slot.cancel()),
                ("j-2", &other, other_slot.cancel()),
            ] {
                assert_eq!(
                    wave.cancel_reason(),
                    withdraws.then_some(TurnEndCancelReason::BranchAdvanced)
                );
                let row = current_turn_end_attempt(db, job).await.unwrap().unwrap();
                assert!(row.reason.as_deref().unwrap().contains(expected), "{row:?}");
                transition_turn_end_attempt(&orch, job, id, "deferred", Some("node busy")).unwrap();
                transition_turn_end_attempt(&orch, job, id, "submitted", None).unwrap();
            }
            let plan = std::sync::Arc::new(WavePlan {
                changed_paths: None,
                base_lint: None,
                capture: None,
                head: "old-head-0123456789".into(),
                governing_revision: None,
                base: "old-base".into(),
                tree_hash: "old-tree".into(),
                checks: Default::default(),
                applicable_names: Default::default(),
                whole_suite_hashes: Default::default(),
                input_hashes: Default::default(),
                expected_toolchain: String::new(),
                unsupported: Default::default(),
            });
            slot.cancel().set_runtime_status(&attempt, plan);
            slot.finish("completed", "finished at original head").await;
            other_slot.finish("withdrawn", "branch advanced").await;
            // What `record_wave_plan` writes for a wave that planned its head.
            db.execute(
                "UPDATE turn_end_check_attempts SET sealed_commit = 'old-head-0123456789' WHERE id = ?1",
                (attempt.clone(),),
            )
            .await
            .unwrap();
            assert_eq!(
                settled_wave_head(db, "j-1").await.unwrap(),
                Some(SettledWaveHead {
                    head: "old-head-0123456789".into(),
                    kept_across: vec![expected.to_string()],
                    declined_onto: None,
                }),
                "the reviewer is told which carry the kept wave was kept across"
            );
            assert_eq!(
                settled_wave_head(db, "j-2").await.unwrap(),
                None,
                "a wave that ended before planning names no head"
            );
            let declined = format!(
                "\n{BRANCH_ADVANCE_PREFIX}replay: comparison unchanged\
                 {BRANCH_ADVANCE_SEPARATOR}{BRANCH_ADVANCE_KEPT}{}",
                declined_carry_evidence("main", "0123456789abcdef", "fedcba9876543210")
            );
            assert_eq!(
                declined_carry_onto(&declined).as_deref(),
                Some("main@0123456789ab"),
                "a declined carry reads back as the base the head is behind: {declined}"
            );
            assert!(
                kept_branch_advances(&declined).len() == 1,
                "a declined carry is not read as a kept advance"
            );
        }
    }

    #[tokio::test]
    async fn branch_advance_evidence_is_append_only_across_failure_and_restart() {
        use crate::execution::checks::BranchAdvance;
        use crate::orchestrator::base_advance::ReplayComparison;
        let orch = launchability_orchestrator("active", "complete").await;
        let attempt = request_turn_end_attempt(&orch, "j-1").unwrap();
        let evidence = BranchAdvance::BaseReplay {
            comparison: ReplayComparison::Unreadable {
                reason: "store timed out".into(),
            },
        };
        for _ in 0..2 {
            record_branch_advance(&orch.db.local, "j-1", &attempt, &evidence)
                .await
                .unwrap();
        }
        abandon_turn_end_attempt(&orch, "j-1", &attempt, "guard dropped").unwrap();
        let row = current_turn_end_attempt(&orch.db.local, "j-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.reason
                .as_deref()
                .unwrap()
                .matches("store timed out")
                .count(),
            2
        );
        transition_turn_end_attempt(&orch, "j-1", &attempt, "claimed", None).unwrap();
        reconcile_turn_end_attempts_on_startup(&orch).await;
        let row = current_turn_end_attempt(&orch.db.local, "j-1")
            .await
            .unwrap()
            .unwrap();
        assert!(attempt_interrupted_by_restart(
            &row.state,
            row.reason.as_deref()
        ));
        assert_eq!(
            row.reason
                .as_deref()
                .unwrap()
                .matches("store timed out")
                .count(),
            2
        );
    }

    /// The cairn/4873 specimen. A PR owner idle for half an hour has its cell
    /// residency moved to `AwaitingReclaim`, and its wave used to be withdrawn
    /// for it, terminally, with nothing to re-arm it. A wave is a pure-verdict
    /// batch built from the sealed commit; the owner's cell is not where it runs,
    /// so neither reclaim phase may withhold it.
    #[tokio::test]
    async fn a_reclaiming_owner_cell_never_withholds_its_wave() {
        let orch = launchability_orchestrator("active", "complete").await;
        let job = ResidencyHolder::Job {
            job_id: "j-1".into(),
        };
        for phase in [ResidencyPhase::AwaitingReclaim, ResidencyPhase::Releasing] {
            orch.fleet
                .seed_cells_for_test(vec![cell_held_by(job.clone(), phase)]);
            assert_eq!(
                turn_end_launchability(&orch, "j-1").await,
                WaveLaunchability::Ready,
                "{phase:?}"
            );
        }
    }

    /// What still withdraws a wave: the lifecycle of the issue and the job.
    #[tokio::test]
    async fn a_resolved_issue_or_cancelled_job_still_withdraws_its_wave() {
        let merged = launchability_orchestrator("merged", "complete").await;
        assert_eq!(
            turn_end_launchability(&merged, "j-1").await,
            WaveLaunchability::Withdrawn(WaveWithdrawal::IssueResolved("merged".into()))
        );
        let cancelled = launchability_orchestrator("active", "cancelled").await;
        assert_eq!(
            turn_end_launchability(&cancelled, "j-1").await,
            WaveLaunchability::Withdrawn(WaveWithdrawal::JobCancelled)
        );
        assert_eq!(
            turn_end_launchability(&cancelled, "j-unknown").await,
            WaveLaunchability::Withdrawn(WaveWithdrawal::JobUnknown)
        );
    }

    /// A delivery builder resting Idle between turns with its PR open is the
    /// quiet node a review wave exists for: its head turn is complete and it
    /// holds no fleet work, so its wave takes admission at once and records no
    /// deferral. The same builder with a live head turn reads as busy, so the
    /// quiet answer comes from the builder's state, not from a blind probe.
    #[tokio::test]
    async fn a_quiet_idle_delivery_builder_does_not_defer_its_wave() {
        let orch = launchability_orchestrator("active", "idle").await;
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('s-1', 'j-1', 'claude', 'open', 1, 1, 1);
             INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES('t-1', 's-1', 'j-1', 1, 'complete', 'initial', 1, 1);
             UPDATE jobs SET delivery_lifecycle = 1, branch = 'b', current_session_id = 's-1',
                             current_turn_id = 't-1' WHERE id = 'j-1';
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                        target_branch, status, opened_at, updated_at)
               VALUES('mr-1', 'j-1', 'p', 'i', 'PR', 'b', 'main', 'open', 1, 1);",
        )
        .await
        .unwrap();
        let attempt = request_turn_end_attempt(&orch, "j-1").unwrap();

        let started = std::time::Instant::now();
        let settle =
            defer_until_node_settles(&orch, "j-1", &attempt, &TurnEndCancel::default()).await;
        assert_eq!(settle, WaveSettle::Proceed);
        assert!(
            started.elapsed() < std::time::Duration::from_millis(WAVE_SETTLE_POLL_MS),
            "a quiet node is admitted without waiting a poll"
        );
        let row = current_turn_end_attempt(db, "j-1").await.unwrap().unwrap();
        assert_eq!(row.id, attempt);
        assert_ne!(row.state, "deferred", "{row:?}");
        assert!(
            !row.reason
                .as_deref()
                .unwrap_or_default()
                .contains("deferring"),
            "a wave that never waited records no deferral: {row:?}"
        );
        assert_eq!(orch.review_deferrals.unreviewed_for("j-1"), None);

        db.execute("UPDATE turns SET state = 'running' WHERE id = 't-1'", ())
            .await
            .unwrap();
        assert!(
            crate::messages::delivery::head_turn_for_job_async(&orch, "j-1")
                .await
                .mid_work_reason()
                .is_some(),
            "a live head turn is the work a wave defers to"
        );
    }

    fn outcome(
        name: &str,
        passed: bool,
        kind: Option<CheckFailureKind>,
        output: &str,
    ) -> CheckOutcome {
        CheckOutcome {
            left_running: None,
            consumer_guard: None,
            cancelled: None,
            name: name.to_string(),
            passed,
            exit_code: if passed { Some(0) } else { Some(1) },
            failure_kind: kind,
            parsed: None,
            output_tail: output.to_string(),
            cached: false,
            recorded: None,
            duration_ms: 1,
            suppressed_after: None,
            not_recorded: None,
        }
    }

    /// A notice carrying a genuine red, with `state` as its delivery identity.
    fn red_notice(state: Option<&str>) -> TurnCheckNotice {
        TurnCheckNotice {
            state: state.map(str::to_string),
            news: Some("sha256:red".to_string()),
            red: true,
        }
    }

    fn status(name: &str, state: NodeCheckState) -> NodeCheckStatus {
        NodeCheckStatus {
            observation_id: None,
            citation: None,
            job_id: "job".to_string(),
            request_id: None,
            name: name.to_string(),
            state,
            policy: "advisory".to_string(),
            when: "write".to_string(),
            cached: None,
            duration_ms: Some(1234),
            ran_at: Some(1),
            passed: None,
            failed: None,
            skipped: None,
            deferred: None,
            parser: None,
            complete: None,
            selection: None,
            suite_failures: None,
            failure_names: Vec::new(),
            output_tail: None,
            failure_kind: None,
            suppressed_after: None,
            executor: None,
            verified_on: None,
            notice: None,
            lint_findings: None,
            declared_unverified: None,
            progress: None,
            base_attribution: None,
            evidence: None,
            plan_audit_note: None,
        }
    }

    #[test]
    fn fingerprint_is_order_independent_and_state_sensitive() {
        let rust = outcome("rust", false, None, "assertion A");
        let lint = outcome("lint", true, None, "");
        let first = turn_check_fingerprint("tree", &[rust, lint]).unwrap();
        let second = turn_check_fingerprint(
            "tree",
            &[
                outcome("lint", true, None, ""),
                outcome("rust", false, None, "assertion A"),
            ],
        )
        .unwrap();
        assert_eq!(first, second);
        assert_ne!(
            first,
            turn_check_fingerprint("tree", &[outcome("rust", false, None, "assertion A")]).unwrap()
        );
    }

    /// Verdict versus no verdict: an infrastructure-only lane has no actionable
    /// verdict, so it hashes as neither the green nor the red it might have been.
    #[test]
    fn fingerprint_distinguishes_green_red_and_no_verdict() {
        let red = turn_check_fingerprint("tree", &[outcome("rust", false, None, "same")]).unwrap();
        let infrastructure = turn_check_fingerprint(
            "tree",
            &[outcome(
                "rust",
                false,
                Some(CheckFailureKind::Infrastructure),
                "same",
            )],
        )
        .unwrap();
        assert_ne!(red, infrastructure);
    }

    #[test]
    fn fingerprint_fails_open_when_required_identity_is_ambiguous() {
        assert!(turn_check_fingerprint("", &[outcome("rust", true, None, "")]).is_none());
        assert!(turn_check_fingerprint("tree", &[]).is_none());
    }

    #[test]
    fn delivery_decision_dampens_equal_red_and_green_states() {
        assert_eq!(
            turn_check_delivery(Some(Some("red")), None, true),
            TurnCheckDelivery::Deliver("ambiguous/fail-open")
        );
        assert_eq!(
            turn_check_delivery(None, Some("green"), false),
            TurnCheckDelivery::Deliver("green")
        );
    }

    /// The cairn/4658 line, at the seam that produced it.
    ///
    /// A turn-end wave is spawned at a turn boundary and settles whenever its
    /// slowest lane finishes -- 28 minutes later in the specimen, a cold cargo
    /// build. The whole failure-and-successor sequence happened inside that
    /// window, so by the time this function ran, the recipient's execution had
    /// failed AND been superseded AND had its successor adopt its committed
    /// head. The push went out at `Wake::Wake` and resurrected the dead builder
    /// for five more turns against the files its successor was editing.
    ///
    /// The verdict must still be RECORDED -- it stays readable at the node's
    /// `/checks` and in the attention ledger -- and must not be able to rouse.
    #[tokio::test]
    async fn a_superseded_recipients_red_verdict_is_recorded_but_cannot_rouse() {
        let db = cairn_core_base::storage::migrated_test_db("turn-check-superseded.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',4658,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq, lifecycle)
               VALUES('e1','r','i','p','failed',1,1,'superseded');
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq, lifecycle)
               VALUES('e2','r','i','p','running',2,2,'canonical');
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('job-1','p','i','e1','cancelled','builder','builder',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('job-2','p','i','e2','running','builder','builder',2,2);",
        )
        .await
        .unwrap();

        let superseded_uri = "cairn://p/proj/4658/1/builder/checks";
        let (delivery, wake) =
            persist_turn_check_delivery(&db, "job-1", superseded_uri, &red_notice(Some("red")))
                .await
                .unwrap();

        assert_eq!(
            delivery,
            TurnCheckDelivery::Deliver("new"),
            "the verdict is still delivered and readable; only its wake level changes"
        );
        assert_eq!(
            wake,
            Some(attention_push::Wake::Passive),
            "a superseded node's check verdict must not be able to wake it"
        );
        let pushes = attention_push::list_pending(&db, "job-1").await.unwrap();
        assert_eq!(
            pushes.len(),
            1,
            "the push is written, not dropped: the attention stays inspectable"
        );
        assert_eq!(pushes[0].wake, attention_push::Wake::Passive);

        // The guard that gives the assertion above teeth: the SAME call for the
        // canonical successor still rouses. Without this, a fence that
        // downgraded everything would look correct.
        let (_, wake) = persist_turn_check_delivery(
            &db,
            "job-2",
            "cairn://p/proj/4658/2/builder/checks",
            &red_notice(Some("red")),
        )
        .await
        .unwrap();
        assert_eq!(
            wake,
            Some(attention_push::Wake::Wake),
            "the canonical successor's red must still rouse it"
        );
    }

    #[tokio::test]
    async fn unchanged_persistent_red_creates_one_turn_checks_wake() {
        let db = cairn_core_base::storage::migrated_test_db("turn-check-delivery.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','complete','builder',1,1);",
        )
        .await
        .unwrap();
        let uri = "cairn://p/proj/1/1/builder/checks";
        let first = turn_check_fingerprint(
            "same-tree",
            &[outcome("rust-tests", false, None, "first flaky failure")],
        );
        let second = turn_check_fingerprint(
            "same-tree",
            &[outcome(
                "rust-tests",
                false,
                None,
                "different flaky failures and tail",
            )],
        );

        assert_eq!(
            persist_turn_check_delivery(&db, "job", uri, &red_notice(first.as_deref()))
                .await
                .unwrap(),
            (
                TurnCheckDelivery::Deliver("new"),
                Some(attention_push::Wake::Wake)
            )
        );
        assert_eq!(
            persist_turn_check_delivery(&db, "job", uri, &red_notice(second.as_deref()))
                .await
                .unwrap(),
            (TurnCheckDelivery::Suppress, None)
        );
        let pushes = attention_push::list_pending(&db, "job").await.unwrap();
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, format!("turn-checks:{uri}"));
        assert_eq!(pushes[0].wake, attention_push::Wake::Wake);
    }

    /// A lane Cairn declined to run, as `record_suppressed_check` builds it: the
    /// stored evidence row's kind rides along as hidden metadata, while the
    /// renderer prints the same suppression line whatever that kind is.
    fn suppressed(name: &str, stored_kind: CheckFailureKind, output: &str) -> CheckOutcome {
        CheckOutcome {
            exit_code: None,
            suppressed_after: Some(3),
            ..outcome(name, false, Some(stored_kind), output)
        }
    }

    /// cairn/4820, through the production seam. One ordinary red holds steady on
    /// one sealed tree while the machine-dependent lanes beside it cycle through
    /// every non-verdict shape a wave can hand back: a fresh substrate failure, a
    /// NoMatchingExecutor refusal, a submission-time suppression carrying any
    /// stored kind, and a lane the turn-end pre-filter dropped entirely. The agent
    /// has nothing new to act on at any step, so it must be roused exactly once.
    ///
    /// Each wake is consumed between waves, as a roused builder's turn stamps it
    /// delivered: an undelivered same-key push is superseded in place, so counting
    /// pending rows alone could never see a second wake.
    #[tokio::test]
    async fn infrastructure_churn_beside_a_fixed_genuine_red_wakes_once() {
        use CheckFailureKind::{Capacity, Infrastructure, SpawnError};

        let db = cairn_core_base::storage::migrated_test_db("turn-check-infra-churn.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',4812,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','complete','builder',1,1);",
        )
        .await
        .unwrap();
        let uri = "cairn://p/proj/4812/1/builder/checks";
        let key = format!("turn-checks:{uri}");
        let tree = "tree-4812";

        let red = |tail: &str| outcome("rust-tests", false, None, tail);
        let lint = || outcome("lint", true, None, "");
        let windows = "executor-windows-check";
        let frontend = "frontend-tests";

        // The 11:54 and 11:56 specimen: byte-identical briefings, different
        // hidden metadata on the suppressed lanes.
        let at_1154 = vec![
            red("6 of 12 failed"),
            lint(),
            suppressed(windows, Capacity, "no machine"),
            suppressed(frontend, Infrastructure, "sccache died"),
        ];
        let at_1156 = vec![
            red("6 of 12 failed"),
            lint(),
            suppressed(windows, Infrastructure, "no machine"),
            suppressed(frontend, SpawnError, "sccache died"),
        ];

        let steps: Vec<(&str, Vec<CheckOutcome>)> = vec![
            (
                "1 fresh infrastructure + capacity",
                vec![
                    red("tail one"),
                    lint(),
                    outcome(windows, false, Some(Infrastructure), "toolchain failure"),
                    outcome(frontend, false, Some(Capacity), "no room"),
                ],
            ),
            (
                "2 NoMatchingExecutor",
                vec![
                    red("tail two"),
                    lint(),
                    outcome(
                        windows,
                        false,
                        Some(Infrastructure),
                        "No enrolled machine on windows exists",
                    ),
                    outcome(frontend, false, Some(Capacity), "no room"),
                ],
            ),
            (
                "3 windows suppressed (stored capacity)",
                vec![
                    red("tail three"),
                    lint(),
                    suppressed(windows, Capacity, "no machine"),
                    outcome(frontend, false, Some(Infrastructure), "sccache died"),
                ],
            ),
            (
                "4 windows dropped by pre-filter, frontend suppressed",
                vec![
                    red("tail four"),
                    lint(),
                    suppressed(frontend, Infrastructure, "sccache died"),
                ],
            ),
            (
                "5 windows infrastructure again",
                vec![
                    red("tail five"),
                    lint(),
                    outcome(windows, false, Some(Infrastructure), "toolchain failure"),
                    suppressed(frontend, Infrastructure, "sccache died"),
                ],
            ),
            ("6 the 11:54 set", at_1154),
            ("7 the 11:56 set", at_1156),
            (
                "8 lint genuinely breaks",
                vec![
                    red("tail eight"),
                    outcome("lint", false, None, "clippy: unused import"),
                    outcome(windows, false, Some(Capacity), "no room"),
                    suppressed(frontend, SpawnError, "sccache died"),
                ],
            ),
        ];

        let mut decisions = Vec::new();
        let mut consumed_wakes = Vec::new();
        for (label, outcomes) in &steps {
            let delivered = deliver_turn_check_outcomes(&db, "job", uri, tree, "head", outcomes)
                .await
                .unwrap();
            decisions.push(format!(
                "{label}: {:?} / {:?}",
                delivered.delivery, delivered.wake
            ));
            for push in attention_push::list_pending(&db, "job").await.unwrap() {
                if push.key == key && push.wake == attention_push::Wake::Wake {
                    consumed_wakes.push(label.to_string());
                }
                attention_push::stamp_delivered(
                    &db,
                    std::slice::from_ref(&push.id),
                    &format!("turn-{label}"),
                )
                .await
                .unwrap();
            }
        }
        let trace = decisions.join("\n");

        assert_eq!(
            consumed_wakes,
            vec![steps[0].0.to_string(), steps[7].0.to_string()],
            "infrastructure churn beside a fixed genuine red must wake once, and only a \
             genuine flip may wake again; per-step decisions:\n{trace}"
        );
        for (index, decision) in decisions.iter().enumerate().take(7).skip(1) {
            assert!(
                decision.ends_with("Suppress / None"),
                "step {} must be dampened; per-step decisions:\n{trace}",
                index + 1
            );
        }
        assert!(
            decisions[7].ends_with("Deliver(\"changed\") / Some(Wake)"),
            "a genuine flip must still wake; per-step decisions:\n{trace}"
        );
    }

    use crate::execution::checks_status::WaveCadence;

    /// A dispatching lane's line keeps the machine and slot it runs on, and a
    /// queued lane's placement account appears once: whole on `/checks`, and
    /// as a bounded summary naming `/checks` where the PR read inlines it.
    #[test]
    fn checks_and_pr_lane_lines_keep_machine_and_slot() {
        use crate::execution::checks_settlement::{ChecksSnapshot, Moving, Settlement};
        use crate::execution::checks_status::{LaneProgress, LANE_SUMMARY_CHARS};
        let reason = "every eligible machine is provisioning another cell for this project";
        let refusals = (0..10)
            .map(|n| format!("linux-{n}: no announced room fits: needs 39 GiB (room #{n})"))
            .collect::<Vec<_>>()
            .join("; ");
        let account = format!(
            "{reason}; parked since 09:12:03Z; placement of request \
             8f0c2e9a-5b1d-4c3e-9f00-0000000000a1 (attempt 3c7d): {refusals}; \
             superseded refusals: linux-2 declined, room #3 announced since"
        );
        let mut queued = status("rust-tests", NodeCheckState::Running);
        queued.progress = Some(LaneProgress::Dispatching {
            dispatch_phase: "queued".into(),
            label: Some("queued".into()),
            diagnostic: Some(account.clone()),
            since_unix_ms: Some(now_unix_ms() - 12 * 60_000 - 30_000),
        });
        let checks = "cairn://p/cairn/1/1/builder/checks";
        let section = |full_account| {
            format_checks_section_under(
                Some("Review wave for `abc`: submitted 13m ago (attempt `a`)"),
                std::slice::from_ref(&queued),
                WaveCadence::default(),
                full_account,
            )
            .unwrap()
        };
        let full = section(None);
        assert_eq!(full.matches(&account).count(), 1, "{full}");
        let summarized = section(Some(checks));
        let summary = summarized
            .lines()
            .find_map(|line| line.strip_prefix("- rust-tests: "))
            .unwrap();
        assert!(summary.chars().count() <= LANE_SUMMARY_CHARS, "{summary}");
        assert!(
            summary.starts_with("queued for 12m 3") && summary.contains(reason),
            "{summary}"
        );
        for left_out in ["8f0c2e9a", "parked since", "superseded", "linux-9"] {
            assert!(!summarized.contains(left_out), "{left_out}: {summarized}");
        }
        assert_eq!(summarized.matches(checks).count(), 1, "{summarized}");
        // The bound holds whatever the head; other progress is never cut.
        let long_label = LaneProgress::Dispatching {
            dispatch_phase: "queued".into(),
            label: Some("q".repeat(400)),
            diagnostic: Some(account.clone()),
            since_unix_ms: None,
        };
        assert!(long_label.summary(0).chars().count() <= LANE_SUMMARY_CHARS);
        let finished = LaneProgress::Finished {
            since_unix_ms: None,
            annotation: Some("f".repeat(400)),
        };
        assert_eq!(finished.summary(0), finished.describe(0));

        for slot in ["cell-2", "pending"] {
            let mut lane = status("rust", NodeCheckState::Running);
            lane.progress = Some(LaneProgress::Dispatching {
                dispatch_phase: "running".into(),
                label: Some("running checks".into()),
                diagnostic: Some(format!(
                    "running on [fedora](cairn://executors/fedora), slot {slot} since 09:48:09Z"
                )),
                since_unix_ms: Some(9),
            });
            let node = format_checks_section(&[lane.clone()], WaveCadence::default()).unwrap();
            let snapshot = ChecksSnapshot {
                statuses: vec![lane],
                settlement: Settlement::Moving(Moving {
                    running: vec!["rust".into()],
                    awaiting: vec![],
                    reason: "executing".into(),
                    waiting_on_turn: false,
                }),
                terminal_reason: None,
                wave_state: None,
                retired: None,
                platform_gaps: Vec::new(),
            };
            let pr = snapshot.lane_account(None).lines.join("\n");
            for rendered in [node, pr] {
                assert!(
                    rendered.contains("[fedora](cairn://executors/fedora)"),
                    "{rendered}"
                );
                assert!(rendered.contains(&format!("slot {slot}")), "{rendered}");
            }
        }
    }

    #[test]
    fn section_renders_running_with_log_tail() {
        let mut running = status("rust", NodeCheckState::Running);
        running.output_tail = Some("compiling...\nrunning tests".to_string());
        let s = format_checks_section(&[running], WaveCadence::writing_for_test()).unwrap();
        assert!(s.contains("running tests"));
    }

    /// The board's states read as the projection's progress: one running member,
    /// finished members awaiting the engine, the rest queued behind the runner,
    /// and a member another request's execution is answering.
    #[test]
    fn a_wave_board_maps_to_lane_progress() {
        use crate::execution::checks_status::{wave_lane_progress, LaneProgress};
        let entry = |name: &str, state: &str| crate::runs::batches::types::CheckStatusEntry {
            index: 0,
            name: name.into(),
            state: state.into(),
            annotation: (state == "finished")
                .then(|| "finished in 2s (exit 1); awaiting recording".into()),
            cached: false,
            since_unix_ms: Some(7),
        };
        let board = [
            entry("a", "finished"),
            entry("b", "running"),
            entry("c", "pending"),
            entry("d", "shared"),
        ];
        let request = "req-1".to_string();
        assert_eq!(
            wave_lane_progress(&board, "a", None),
            Some(LaneProgress::Finished {
                since_unix_ms: Some(7),
                annotation: Some("finished in 2s (exit 1); awaiting recording".into()),
            })
        );
        assert_eq!(
            wave_lane_progress(&board, "b", None),
            Some(LaneProgress::Running {
                since_unix_ms: Some(7)
            })
        );
        assert_eq!(
            wave_lane_progress(&board, "c", None),
            Some(LaneProgress::Queued {
                behind: Some("b".into())
            })
        );
        assert_eq!(
            wave_lane_progress(&board, "d", Some(&request)),
            Some(LaneProgress::Shared {
                request_id: Some(request.clone())
            })
        );
        assert_eq!(wave_lane_progress(&board, "unplanned", None), None);
    }

    #[test]
    fn section_renders_cached_verdicts_and_inlines_failure_output() {
        // Tallies are test counts only when a test runner produced them, as
        // `status_from_row` always records alongside them.
        let mut passed = status("rust", NodeCheckState::Passed);
        passed.parser = Some("nextest".to_string());
        passed.passed = Some(12);
        passed.failed = Some(0);
        let mut failed = status("frontend", NodeCheckState::Failed);
        failed.failed = Some(2);
        failed.passed = Some(38);
        failed.output_tail = Some("assertion failed: left == right".to_string());
        let s = format_checks_section(&[passed, failed], WaveCadence::default()).unwrap();
        assert!(s.contains("assertion failed: left == right"));
    }

    /// An unverified lane says `unverified` once, whether its reason was
    /// declared (a lint lane with no baseline) or derived from its result.
    #[test]
    fn an_unverified_lane_says_unverified_once_on_checks() {
        let mut lint = status("rust-lint", NodeCheckState::Unverified);
        lint.declared_unverified = Some("no baseline for main tree abc".to_string());
        let plain = status("rust-tests", NodeCheckState::Unverified);
        let s = format_checks_section(&[lint, plain], WaveCadence::default()).unwrap();
        assert!(
            s.contains("- ⚠ rust-lint: unverified \u{2014} no baseline for main tree abc\n"),
            "{s}"
        );
        assert!(
            s.contains("- ⚠ rust-tests: unverified \u{2014} no structured coverage result\n"),
            "{s}"
        );
        assert!(!s.contains("unverified \u{2014} unverified"), "{s}");
    }

    /// An unverified lint lane lists its tree beneath its line, the branch's
    /// diff first; a judged lint lane renders as it always has.
    #[test]
    fn an_unverified_lint_lane_lists_its_tree_findings_beneath_it() {
        use crate::execution::lint_baseline::{ShownLintFinding, UnattributedLintFindings};
        let citation = "[rust-lint@1542233c033a](cairn://p/cairn/check-observations/424649)";
        let mut unverified = status("rust-lint", NodeCheckState::Unverified);
        unverified.declared_unverified = Some("no baseline for main tree abc".to_string());
        unverified.citation = Some(citation.to_string());
        unverified.lint_findings = Some(UnattributedLintFindings {
            tool: "clippy".to_string(),
            total: 9,
            in_branch_diff: Some(1),
            shown: vec![
                ShownLintFinding {
                    file: "src/wakes/tests.rs".to_string(),
                    rule: Some("needless_borrows_for_generic_args".to_string()),
                    message: Some("the borrowed expression".to_string()),
                    count: 1,
                    in_branch_diff: true,
                },
                ShownLintFinding {
                    file: "src/foo.rs".to_string(),
                    rule: Some("dead_code".to_string()),
                    message: None,
                    count: 2,
                    in_branch_diff: false,
                },
            ],
            more: 6,
        });
        let passed = status("lint", NodeCheckState::Passed);
        let before =
            format_checks_section(std::slice::from_ref(&passed), WaveCadence::default()).unwrap();
        let s = format_checks_section(&[unverified, passed], WaveCadence::default()).unwrap();
        assert!(
            s.contains(&format!(
                "no baseline for main tree abc {citation}\n\
                 \x20 - 9 clippy finding(s) in the tree, 1 in branch diff\n\
                 \x20 - [in branch diff] src/wakes/tests.rs needless_borrows_for_generic_args \u{2014} the borrowed expression\n\
                 \x20 - src/foo.rs dead_code (\u{d7}2)\n\
                 \x20 - \u{2026} and 6 more: {citation}\n"
            )),
            "{s}"
        );
        assert!(
            s.ends_with(&before["\n### Systematic checks\n\n".len()..]),
            "{s}"
        );
    }

    #[test]
    fn unknown_executor_name_is_not_a_turn_end_red_or_infrastructure_signal() {
        let kind = CheckFailureKind::UnknownExecutorName;
        let cause =
            "Configuration error: Unknown executor.name 'old-name'. Enrolled names: new-name.";
        let warning = outcome("lint", false, Some(kind), cause);
        let outcomes = [warning];
        assert!(!TurnCheckNotice::of("tree", &outcomes).red);
        assert!(!reports_fresh_infrastructure(&outcomes));
        assert!(configuration_warning_notice(&outcomes).is_some());
        let mut lane = status("lint", NodeCheckState::Unverified);
        lane.failure_kind = Some(kind.as_str().into());
        lane.output_tail = Some(cause.into());
        let section = format_checks_section(&[lane], WaveCadence::default()).unwrap();
        assert!(section.contains(cause), "{section}");
        assert!(!section.contains("died"), "{section}");
        assert!(!section.contains("breaker"), "{section}");
    }

    /// A run that ended without a verdict is not a red, and a tripped breaker
    /// says so rather than replaying the last failure as one.
    #[test]
    fn section_renders_died_and_breaker_lanes_apart_from_reds() {
        let mut died = status("external-host", NodeCheckState::Failed);
        died.failure_kind = Some("infrastructure".to_string());
        died.output_tail = Some("could not materialize commit".to_string());
        let mut breaker = status("rust-lint", NodeCheckState::Failed);
        breaker.failure_kind = Some("infrastructure".to_string());
        breaker.suppressed_after = Some(3);
        let s = format_checks_section(&[died, breaker], WaveCadence::default()).unwrap();
        assert!(s.contains("could not materialize commit"), "{s}");
    }

    #[test]
    fn empty_log_file_exists_but_yields_no_tail() {
        // A running-but-silent check: the file exists (started) but its tail is
        // None until it emits. The status model must key RUNNING off existence,
        // not off a non-empty tail, or a quiet check looks queued.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("cairn-checks-tail-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("frontend-build.log");

        std::fs::write(&path, b"").unwrap();
        assert!(path.exists());
        assert_eq!(read_log_tail(&path, LOG_TAIL_CHARS), None);

        std::fs::write(&path, b"compiling...\n").unwrap();
        assert_eq!(
            read_log_tail(&path, LOG_TAIL_CHARS).as_deref(),
            Some("compiling...")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn large_log_tail_is_bounded_and_fast() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "cairn-checks-tail-large-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rust-full.log");
        let mut file = std::fs::File::create(&path).unwrap();
        let chunk = vec![b'x'; 1024 * 1024];
        for _ in 0..16 {
            std::io::Write::write_all(&mut file, &chunk).unwrap();
        }
        std::io::Write::write_all(&mut file, b"\nfinal cargo line\n").unwrap();
        drop(file);

        let output = read_log_tail(&path, LOG_TAIL_CHARS).unwrap();

        assert!(output.ends_with("final cargo line"));
        assert_eq!(output.chars().count(), LOG_TAIL_CHARS);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn log_tail_preserves_multibyte_utf8_boundary() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "cairn-checks-tail-utf8-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("frontend.log");
        std::fs::write(&path, format!("{}DONE\n", "é".repeat(3_000))).unwrap();

        let output = read_log_tail(&path, 8).unwrap();
        assert_eq!(output, "ééééDONE");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sanitize_log_name_slugs_unsafe_chars() {
        assert_eq!(sanitize_log_name("weird/name space"), "weird_name_space");
    }

    #[test]
    fn checks_uri_uses_canonical_job_shape() {
        let mut coords = JobCoords {
            project_id: "p".into(),
            repository_path: "/repo".into(),
            branch: "agent/test".into(),
            base_branch: None,
            project_key: "cairn".into(),
            number: 42,
            exec_seq: 2,
            node_segment: "review-rust".into(),
            parent_segment: Some("builder".into()),
            is_workflow: false,
        };
        assert_eq!(
            checks_uri_for_job(&coords),
            "cairn://p/cairn/42/2/builder/task/review-rust/checks"
        );

        coords.node_segment = "workflow".into();
        coords.parent_segment = Some("coordinator".into());
        coords.is_workflow = true;
        assert_eq!(
            checks_uri_for_job(&coords),
            "cairn://p/cairn/42/2/workflow/checks"
        );

        coords.node_segment = "builder".into();
        coords.parent_segment = None;
        coords.is_workflow = false;
        assert_eq!(
            checks_uri_for_job(&coords),
            "cairn://p/cairn/42/2/builder/checks"
        );
    }

    /// The wave's head, fork point, target tip, and zero-delta tree all come
    /// from its one capture. None of them is a second resolution of a moving
    /// name, and `jobs.base_commit` (the row that goes stale, CAIRN-3108) is
    /// never read.
    #[test]
    fn the_wave_reads_every_coordinate_from_its_one_capture() {
        let source = include_str!("checks_turn_end.rs");
        let body = source
            .split_once("async fn run_turn_end_checks_inner(")
            .unwrap()
            .1
            .split_once("\n}\n")
            .unwrap()
            .0;
        assert_eq!(body.matches("capture_review_head(").count(), 1);
        for forbidden in [
            "cairn_vcs::resolve_coordinate(",
            "live_job_branch_range(",
            // Split so this needle is not itself a jobs.base_commit SQL site to
            // the cairn-db reach guard; this file stays unsanctioned there.
            concat!("base_commit", " FROM jobs"),
            "merge_base(",
        ] {
            assert!(
                !body.contains(forbidden),
                "the wave re-resolves via {forbidden}"
            );
        }
    }

    const CODEX_PIN: &str = "src-tauri/os/cairn-models/codex-pin.json";

    /// The target's config: the two pin checks run on the write cadence, so
    /// no ordinary review wave plans them, beside one ordinary review check.
    const PIN_BUMP_TARGET_CONFIG: &str = r#"
checks:
  codex-pin:
    command: bun run codex:pin:check
    when: write
    verdictPlatforms: [linux, macos]
  codex-contract:
    command: bun run codex:contract
    when: write
    verdictPlatforms: [linux, macos]
  typecheck:
    command: bunx --bun tsc --noEmit
    when: review
pinBumps:
  codex:
    pin: src-tauri/os/cairn-models/codex-pin.json
    frozen: [integration]
    checks: [codex-pin, codex-contract]
    platforms: [macos, linux]
"#;

    fn modified(path: &str) -> GraphFileChange {
        GraphFileChange {
            path: path.to_string(),
            previous_path: None,
            status: "modified".to_string(),
            additions: 1,
            deletions: 1,
        }
    }

    fn lane(check: &str, platform: &str) -> PinBumpLane {
        PinBumpLane {
            check: check.to_string(),
            platform: platform.to_string(),
        }
    }

    /// Everything a wave plans for `changed` against `target_config`: the
    /// ordinary review lanes by name, and the pinBump lanes the change owes.
    fn wave_lanes(
        target_config: Option<&str>,
        changed: &[GraphFileChange],
    ) -> (Vec<String>, Vec<PinBumpLane>) {
        let (settings, _) =
            crate::config::project_settings::parse_project_settings(PIN_BUMP_TARGET_CONFIG)
                .unwrap();
        let checks = settings.checks.unwrap();
        let inputs = ResolvedInputs::resolve(
            &checks,
            &std::collections::HashMap::new(),
            &TreeSnapshot::empty(),
        );
        let ordinary =
            crate::execution::checks::applicable_turn_end_checks(&checks, &inputs, changed, "")
                .into_iter()
                .map(|plan| plan.name)
                .collect();
        (
            ordinary,
            pin_bump_lanes_owed(target_config, changed).unwrap(),
        )
    }

    /// The 10-27 specimen: the review wave ran the pin checks on one platform,
    /// so the gate refused until someone asked for the other by hand. A head
    /// that changes the pin now plans each spec check on each spec platform,
    /// beside the ordinary lanes.
    #[test]
    fn a_wave_on_a_pin_bump_plans_every_spec_check_on_every_spec_platform() {
        let (ordinary, pin_bump) = wave_lanes(Some(PIN_BUMP_TARGET_CONFIG), &[modified(CODEX_PIN)]);
        assert_eq!(ordinary, vec!["typecheck".to_string()]);
        assert_eq!(
            pin_bump,
            vec![
                lane("codex-contract", "linux"),
                lane("codex-contract", "macos"),
                lane("codex-pin", "linux"),
                lane("codex-pin", "macos"),
            ]
        );

        // A pin renamed away from the declared path still changes it.
        let renamed = GraphFileChange {
            path: "src-tauri/os/cairn-models/codex-pin.old.json".to_string(),
            previous_path: Some(CODEX_PIN.to_string()),
            status: "renamed".to_string(),
            ..modified(CODEX_PIN)
        };
        assert_eq!(
            wave_lanes(Some(PIN_BUMP_TARGET_CONFIG), &[renamed]).1.len(),
            4
        );
    }

    #[test]
    fn a_wave_on_any_other_change_plans_the_ordinary_lanes_only() {
        for changed in [
            vec![modified(
                "src-tauri/os/cairn-models/src/session/codex/pin.rs",
            )],
            vec![modified(crate::config::project_source::CONFIG_REL_PATH)],
        ] {
            assert_eq!(
                wave_lanes(Some(PIN_BUMP_TARGET_CONFIG), &changed),
                (vec!["typecheck".to_string()], Vec::new()),
                "{changed:?}"
            );
        }

        // The lanes come from the target's config alone. A target that
        // declares no pinBumps owes a pin change nothing, whatever the head's
        // own config says, and so does a target with no config at all.
        let no_pin_bumps =
            "checks:\n  typecheck:\n    command: bunx --bun tsc --noEmit\n    when: review\n";
        assert!(wave_lanes(Some(no_pin_bumps), &[modified(CODEX_PIN)])
            .1
            .is_empty());
        assert!(wave_lanes(None, &[modified(CODEX_PIN)]).1.is_empty());
    }

    async fn durability_group_fixture(
        steps: ReviewPersistenceSteps,
    ) -> (std::sync::Arc<ReviewGroupRecorder>, tempfile::TempDir) {
        durability_group_fixture_with_names(steps, &["held", "completed"]).await
    }

    async fn durability_group_fixture_with_names(
        steps: ReviewPersistenceSteps,
        names: &[&str],
    ) -> (std::sync::Arc<ReviewGroupRecorder>, tempfile::TempDir) {
        let orch = launchability_orchestrator("active", "complete").await;
        orch.register_review_log_generation("j-1", "durability-wave");
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO turn_end_check_attempts
             (id,job_id,state,plan_json,created_at,updated_at)
             VALUES('durability-wave','j-1','submitted','{}',1,1);
             UPDATE jobs SET turn_end_check_attempt_id='durability-wave' WHERE id='j-1';",
        )
        .await
        .unwrap();
        let configured: crate::config::project_settings::CheckCommand =
            serde_yaml::from_str("command: 'true'").unwrap();
        let plans: Vec<_> = names
            .iter()
            .copied()
            .map(|name| {
                let (mut plan, input) = uncached_plan(name);
                plan.command = "true".into();
                plan.verdict_platforms =
                    vec![crate::execution::check_identity::gating_platform().into()];
                plan.verdict_environment_names =
                    crate::execution::check_identity::verdict_environment_names(&configured);
                plan.verdict_runtime = crate::execution::check_identity::expected_verdict_runtime(
                    &crate::execution::check_identity::verdict_runtime(&configured),
                    crate::execution::checks::check_toolchain_identity(),
                );
                (plan, input)
            })
            .collect();
        let board = CheckStatusBoard::for_review_wave(&plans, || {});
        let log_dir = tempfile::tempdir().unwrap();
        let recorder = ReviewGroupRecorder {
            orch,
            db,
            project_id: "p".into(),
            job_id: "j-1".into(),
            attempt_id: "durability-wave".into(),
            evaluated: "original-head".into(),
            governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
                "original-definition".into(),
            ),
            tree_hash: "original-tree".into(),
            sealed_coordinates: plans
                .iter()
                .map(|(_, input)| {
                    crate::execution::cache::SealedCheckCoordinate::new(
                        "original-head",
                        cairn_config::project_source::ConfigRevision::InTreeCommit(
                            "original-definition".into(),
                        ),
                        "original-tree",
                        input,
                    )
                })
                .collect(),
            infra_scopes: plans
                .iter()
                .map(|_| crate::execution::cache::InfraScopes::head_only("j-1", "original-head"))
                .collect(),
            plans,
            tool_use_id: "turn-checks:j-1".into(),
            board,
            log_dir: log_dir.path().into(),
            steps,
            outcomes: std::sync::Mutex::new(std::collections::HashMap::new()),
        };
        (std::sync::Arc::new(recorder), log_dir)
    }

    fn durability_group_result() -> crate::execution::checks::CheckGroupResults {
        std::collections::HashMap::from([(
            1,
            Ok(crate::runs::batches::checks::CheckExecResult {
                exit_code: Some(0),
                output: "completed bytes\n".into(),
                timed_out: false,
                duration_ms: Some(7),
                provenance: None,
                publication: None,
            }),
        )])
    }

    async fn durability_group_observation_count(db: &LocalDb) -> i64 {
        db.query_opt_text(
            "SELECT CAST(count(*) AS TEXT) FROM check_result_observations",
            (),
        )
        .await
        .unwrap()
        .unwrap()
        .parse()
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_old_generation_cannot_replace_successor_log() {
        let (recorder, logs) = durability_group_fixture(ReviewPersistenceSteps::default()).await;
        let path = logs.path().join("completed.log");
        let (held, ready) = std::sync::mpsc::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let old = recorder.clone();
        let old_path = path.clone();
        let worker = std::thread::spawn(move || {
            // Pause before entering the guard, not inside the injected writer:
            // an ownership check followed by an unlocked write would be unsafe.
            held.send(()).unwrap();
            resume
                .recv_timeout(std::time::Duration::from_secs(120))
                .unwrap();
            guarded_review_log_write(
                &old.orch,
                &old.job_id,
                &old.attempt_id,
                &old_path,
                "old wave bytes",
                &old.steps.log,
            )
        });
        ready
            .recv_timeout(std::time::Duration::from_secs(120))
            .unwrap();
        recorder
            .orch
            .register_review_log_generation(&recorder.job_id, "successor-wave");
        assert!(guarded_review_log_write(
            &recorder.orch,
            &recorder.job_id,
            "successor-wave",
            &path,
            "new wave bytes",
            &recorder.steps.log,
        )
        .unwrap());
        release.send(()).unwrap();
        assert!(
            !worker.join().unwrap().unwrap(),
            "old generation is skipped"
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), "new wave bytes");

        // Generation is scoped by job, not globally: another job's wave cannot
        // revoke this job's writer.
        recorder
            .orch
            .register_review_log_generation("another-job", "another-wave");
        assert!(guarded_review_log_write(
            &recorder.orch,
            &recorder.job_id,
            "successor-wave",
            &logs.path().join("held.log"),
            "independent member bytes",
            &recorder.steps.log,
        )
        .unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_dropping_callback_keeps_received_result_and_previous_logs() {
        let done = std::sync::Arc::new(tokio::sync::Notify::new());
        let completed = done.clone();
        let steps = ReviewPersistenceSteps {
            observation: std::sync::Arc::new(move |db, observation| {
                let result =
                    crate::execution::cache::record_fresh_check_observation(db, observation);
                completed.notify_one();
                result
            }),
            ..ReviewPersistenceSteps::default()
        };
        let (recorder, logs) = durability_group_fixture(steps).await;
        std::fs::write(logs.path().join("held.log"), "prior wave bytes").unwrap();
        let results = durability_group_result();
        let callback = recorder.callback();
        // Creating the callback transfers receipt to its owned task. A wave
        // cancelled before polling the returned future cannot discard that task.
        drop(callback(&results));
        tokio::time::timeout(std::time::Duration::from_secs(120), done.notified())
            .await
            .expect("detached completed group records despite cancellation");
        assert_eq!(durability_group_observation_count(&recorder.db).await, 1);
        assert_eq!(
            std::fs::read_to_string(logs.path().join("completed.log")).unwrap(),
            "completed bytes\n"
        );
        prepare_log_dir(logs.path());
        assert_eq!(
            std::fs::read_to_string(logs.path().join("held.log")).unwrap(),
            "prior wave bytes"
        );
        assert_eq!(
            std::fs::read_to_string(logs.path().join("completed.log")).unwrap(),
            "completed bytes\n"
        );
        let (plan, input) = &recorder.plans[1];
        assert!(crate::execution::checks::reusable_verdict_for_plan(
            recorder.db.clone(),
            "p",
            &recorder.governing_revision,
            plan,
            input,
            TURN_END_EFFECTIVE_ENV,
        )
        .is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_worker_panic_retains_prior_named_faults() {
        for step in ["log", "observation"] {
            let log = ReviewPersistenceSteps::default().log;
            let steps = ReviewPersistenceSteps {
                observation: std::sync::Arc::new(move |db, observation| {
                    if observation.check_name == "second" {
                        panic!("later member writer panic");
                    }
                    if step == "observation" {
                        return Err(crate::execution::cache::ObservationWriteError::Transient(
                            "first observation failed before later panic".into(),
                        ));
                    }
                    crate::execution::cache::record_fresh_check_observation(db, observation)
                }),
                log: std::sync::Arc::new(move |path, output| {
                    if step == "log" && path.file_name().unwrap() == "first.log" {
                        return Err("first log failed before later panic".into());
                    }
                    log(path, output)
                }),
                ..ReviewPersistenceSteps::default()
            };
            let (recorder, _logs) =
                durability_group_fixture_with_names(steps, &["first", "second"]).await;
            let results = std::collections::HashMap::from([
                (0, durability_group_result().remove(&1).unwrap()),
                (1, durability_group_result().remove(&1).unwrap()),
            ]);
            recorder.callback()(&results).await;
            assert!(recorder
                .board
                .durability_errors()
                .iter()
                .any(|failure| failure.member == "first"
                    && failure.step == step
                    && failure.error.contains("before later panic")));
            tokio::time::timeout(std::time::Duration::from_secs(120), async {
                loop {
                    let facts = turn_end_durability_errors(&recorder.db, "j-1")
                        .await
                        .unwrap();
                    if facts.iter().any(|failure| {
                        failure.member == "first"
                            && failure.step == step
                            && failure.error.contains("before later panic")
                    }) {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("independently owned fact survives later member panic");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_log_fact_sink_does_not_block_observation() {
        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let ready = entered.clone();
        let resume = release.clone();
        let steps = ReviewPersistenceSteps {
            log: std::sync::Arc::new(|_, _| Err("log write failed while fact sink held".into())),
            fact: std::sync::Arc::new(move |_, _, _, _| {
                let ready = ready.clone();
                let resume = resume.clone();
                Box::pin(async move {
                    ready.notify_one();
                    resume.notified().await;
                    Ok(())
                })
            }),
            ..ReviewPersistenceSteps::default()
        };
        let (recorder, _logs) = durability_group_fixture(steps).await;
        let callback = recorder.callback();
        let task =
            cairn_common::task::spawn(async move { callback(&durability_group_result()).await });
        tokio::time::timeout(std::time::Duration::from_secs(120), entered.notified())
            .await
            .expect("fact sink entered");
        tokio::time::timeout(std::time::Duration::from_secs(120), async {
            loop {
                if durability_group_observation_count(&recorder.db).await == 1 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("observation commits without waiting for log-fault sink");
        assert!(!task.is_finished());
        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(120), task)
            .await
            .expect("group completes once fact sink released")
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_worker_failure_preserves_an_already_recorded_red() {
        let steps = ReviewPersistenceSteps {
            observation: std::sync::Arc::new(|db, observation| {
                if observation.check_name == "second" {
                    panic!("second member observation writer panicked");
                }
                crate::execution::cache::record_fresh_check_observation(db, observation)
            }),
            ..ReviewPersistenceSteps::default()
        };
        let (recorder, _logs) =
            durability_group_fixture_with_names(steps, &["first", "second"]).await;
        let mut red = durability_group_result().remove(&1).unwrap().unwrap();
        red.exit_code = Some(1);
        red.output = "a genuine code failure".into();
        let results = std::collections::HashMap::from([
            (0, Ok(red)),
            (1, durability_group_result().remove(&1).unwrap()),
        ]);
        recorder.callback()(&results).await;
        assert_eq!(durability_group_observation_count(&recorder.db).await, 1);
        let verdict = recorder
            .db
            .query_opt_text(
                "SELECT verdict FROM check_result_observations WHERE check_name='first'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(verdict, "failed");
        {
            let outcomes = recorder.outcomes.lock().unwrap();
            assert!(outcomes[&0].is_genuine_failure());
            assert_eq!(outcomes[&0].exit_code, Some(1));
            assert!(outcomes[&0].recorded.is_some());
            assert!(!outcomes[&1].is_genuine_failure());
            assert!(outcomes[&1].recorded.is_none());
            assert_eq!(recorder.board.snapshot()[0].state, "failed");
        }
        let faults = turn_end_durability_errors(&recorder.db, "j-1")
            .await
            .unwrap();
        assert_eq!(faults.len(), 1);
        assert_eq!(faults[0].member, "second");
        assert_eq!(faults[0].step, "completion");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_error_is_logged_before_a_held_fact_sink() {
        const TARGET: &str = "cairn::review_durability";
        crate::log_capture::capture_log(TARGET);
        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let ready = entered.clone();
        let resume = release.clone();
        let steps = ReviewPersistenceSteps {
            fact: std::sync::Arc::new(move |_, _, _, _| {
                let ready = ready.clone();
                let resume = resume.clone();
                Box::pin(async move {
                    ready.notify_one();
                    resume.notified().await;
                    Ok(())
                })
            }),
            ..ReviewPersistenceSteps::default()
        };
        let (recorder, _logs) = durability_group_fixture(steps).await;
        let worker = recorder.clone();
        let task = cairn_common::task::spawn(async move {
            worker
                .record_fault(ReviewDurabilityError {
                    member: "completed".into(),
                    step: "observation".into(),
                    error: "held-fact-sink-original-error".into(),
                })
                .await;
        });
        tokio::time::timeout(std::time::Duration::from_secs(120), entered.notified())
            .await
            .expect("fact sink entered");
        assert!(!task.is_finished(), "fact sink remains held");
        assert!(recorder
            .board
            .durability_errors()
            .iter()
            .any(|failure| failure.error.contains("held-fact-sink-original-error")));
        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(120), task)
            .await
            .expect("released fact sink completes")
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_task_failure_is_visible_without_an_aggregate_panic() {
        let steps = ReviewPersistenceSteps {
            observation: std::sync::Arc::new(|_, _| panic!("injected completion panic")),
            ..ReviewPersistenceSteps::default()
        };
        let (recorder, logs) = durability_group_fixture(steps).await;
        recorder.callback()(&durability_group_result()).await;
        let failures = turn_end_durability_errors(&recorder.db, "j-1")
            .await
            .unwrap();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].step, "completion");
        assert!(failures[0].error.contains("injected completion panic"));
        let outcomes = recorder.outcomes.lock().unwrap();
        assert!(outcomes.contains_key(&1));
        assert!(
            !outcomes[&1].is_genuine_failure(),
            "coordinator panic is not a code verdict"
        );
        assert!(outcomes[&1].exit_code.is_none());
        assert!(logs.path().join("completed.log").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_noncontiguous_members_keep_original_indices_and_coordinates() {
        let (recorder, logs) = durability_group_fixture_with_names(
            ReviewPersistenceSteps::default(),
            &["first", "held", "third"],
        )
        .await;
        let results = std::collections::HashMap::from([
            (2, durability_group_result().remove(&1).unwrap()),
            (0, durability_group_result().remove(&1).unwrap()),
        ]);
        recorder.callback()(&results).await;
        assert_eq!(durability_group_observation_count(&recorder.db).await, 2);
        {
            let outcomes = recorder.outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 2);
            assert_eq!(outcomes[&0].name, "first");
            assert_eq!(outcomes[&2].name, "third");
            assert!(outcomes[&0].recorded.is_some());
            assert!(outcomes[&2].recorded.is_some());
            assert!(!outcomes.contains_key(&1));
        }
        assert_eq!(recorder.board.snapshot()[1].state, "pending");
        assert!(!logs.path().join("held.log").exists());
        for name in ["first", "third"] {
            assert_eq!(
                std::fs::read_to_string(logs.path().join(format!("{name}.log"))).unwrap(),
                "completed bytes\n"
            );
            let coordinate = recorder
                .db
                .query_opt_text(
                    "SELECT commit_sha || ':' || defined_by_commit_sha || ':' || input_hash
                 FROM check_result_observations WHERE check_name=?1",
                    (name,),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                coordinate,
                format!("original-head:original-definition:input-{name}")
            );
        }
    }

    /// cairn/5893. A member the executor reports finished is recorded alone,
    /// while its siblings still run: its observation row exists before its
    /// group completes. The group's own completion, which repeats it, records
    /// only the members no early report reached.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_member_recorded_as_it_finishes_is_not_recorded_again_with_its_group() {
        let (recorder, _logs) = durability_group_fixture_with_names(
            ReviewPersistenceSteps::default(),
            &["fast-a", "slow", "fast-b"],
        )
        .await;
        let complete = crate::execution::checks::complete_each_member_once(recorder.callback());
        let member = || durability_group_result().remove(&1).unwrap();

        complete(&std::collections::HashMap::from([(0, member())])).await;
        assert_eq!(durability_group_observation_count(&recorder.db).await, 1);
        {
            let outcomes = recorder.outcomes.lock().unwrap();
            assert_eq!(outcomes.keys().copied().collect::<Vec<_>>(), [0]);
            assert!(outcomes[&0].recorded.is_some());
        }
        assert_eq!(recorder.board.snapshot()[1].state, "pending");

        complete(&std::collections::HashMap::from([
            (0, member()),
            (1, member()),
            (2, member()),
        ]))
        .await;
        assert_eq!(durability_group_observation_count(&recorder.db).await, 3);
        assert_eq!(recorder.outcomes.lock().unwrap().len(), 3);
    }

    /// cairn/5893. A member whose early recording fails to write is not
    /// counted answered: its group's final call records it, once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_member_whose_early_write_failed_is_recorded_with_its_group() {
        let failed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let steps = ReviewPersistenceSteps {
            observation: std::sync::Arc::new(move |db, observation| {
                if observation.check_name == "fast-a"
                    && !failed.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    return Err(crate::execution::cache::ObservationWriteError::Transient(
                        "injected early observation failure".into(),
                    ));
                }
                crate::execution::cache::record_fresh_check_observation(db, observation)
            }),
            ..ReviewPersistenceSteps::default()
        };
        let (recorder, _logs) =
            durability_group_fixture_with_names(steps, &["fast-a", "slow", "fast-b"]).await;
        let complete = crate::execution::checks::complete_each_member_once(recorder.callback());
        let member = || durability_group_result().remove(&1).unwrap();

        let unrecorded = complete(&std::collections::HashMap::from([(0, member())])).await;
        assert_eq!(unrecorded, std::collections::HashSet::from([0]));
        assert_eq!(durability_group_observation_count(&recorder.db).await, 0);
        assert!(recorder.outcomes.lock().unwrap()[&0]
            .not_recorded
            .as_deref()
            .is_some_and(|reason| reason.contains("injected early observation failure")));

        let unrecorded = complete(&std::collections::HashMap::from([
            (0, member()),
            (1, member()),
            (2, member()),
        ]))
        .await;
        assert!(unrecorded.is_empty());
        assert_eq!(durability_group_observation_count(&recorder.db).await, 3);
        let fast_a_rows = recorder
            .db
            .query_opt_text(
                "SELECT CAST(count(*) AS TEXT) FROM check_result_observations
                 WHERE check_name='fast-a'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fast_a_rows, "1");
        assert!(recorder.outcomes.lock().unwrap()[&0].recorded.is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_observation_and_fact_sink_failure_survives_slot_release_in_memory() {
        const TARGET: &str = "cairn::review_durability";
        crate::log_capture::capture_log(TARGET);
        let steps = ReviewPersistenceSteps {
            observation: std::sync::Arc::new(|_, _| {
                Err(crate::execution::cache::ObservationWriteError::Transient(
                    "injected-observation-and-fact-sink".into(),
                ))
            }),
            fact: std::sync::Arc::new(|_, _, _, _| {
                Box::pin(async { Err("injected fact sink failure".into()) })
            }),
            ..ReviewPersistenceSteps::default()
        };
        let (recorder, logs) = durability_group_fixture(steps).await;
        let slot = recorder
            .orch
            .try_begin_turn_end_checks("j-1", "durability-wave")
            .unwrap();
        drop(slot);
        assert!(recorder.orch.turn_end_check_runtime_status("j-1").is_none());
        recorder.callback()(&durability_group_result()).await;
        assert_eq!(durability_group_observation_count(&recorder.db).await, 0);
        assert!(turn_end_durability_errors(&recorder.db, "j-1")
            .await
            .unwrap()
            .is_empty());
        let board_errors = recorder.board.durability_errors();
        assert_eq!(board_errors.len(), 2);
        assert!(board_errors
            .iter()
            .any(|failure| failure.member == "completed"
                && failure.step == "observation"
                && failure.error.contains("injected-observation-and-fact-sink")));
        assert!(board_errors.iter().any(|failure| failure.step == "fact"
            && failure.error.contains("injected fact sink failure")));
        assert_eq!(
            std::fs::read_to_string(logs.path().join("completed.log")).unwrap(),
            "completed bytes\n"
        );
        assert!(!recorder.outcomes.lock().unwrap()[&1].is_genuine_failure());
        let orch = recorder.orch.clone();
        drop(recorder);
        assert_eq!(orch.review_durability_errors("j-1"), board_errors);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_dispatch_error_keeps_its_reason_without_a_code_failure() {
        let (recorder, logs) = durability_group_fixture(ReviewPersistenceSteps::default()).await;
        let results = std::collections::HashMap::from([(
            1,
            Err(crate::execution::checks::CheckExecutionFailure::substrate(
                crate::execution::checks::SubstrateFailureShape::Dispatch,
                "group-specific reason",
            )),
        )]);
        recorder.callback()(&results).await;
        let outcomes = recorder.outcomes.lock().unwrap();
        assert!(!outcomes[&1].is_genuine_failure());
        assert!(outcomes[&1].output_tail.contains("group-specific reason"));
        assert_eq!(
            std::fs::read_to_string(logs.path().join("completed.log")).unwrap(),
            "group-specific reason"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durability_group_malformed_failure_facts_are_not_silently_empty() {
        let (recorder, _logs) = durability_group_fixture(ReviewPersistenceSteps::default()).await;
        recorder
            .db
            .execute(
                "UPDATE turn_end_check_attempts SET plan_json=?1 WHERE id='durability-wave'",
                (r#"{"durabilityErrors":[{"wrong":"shape"}]}"#,),
            )
            .await
            .unwrap();
        turn_end_durability_errors(&recorder.db, "j-1")
            .await
            .unwrap_err();
    }

    fn uncached_plan(name: &str) -> (CheckPlan, String) {
        (
            CheckPlan {
                workspace_inputs_reusable: true,
                name: name.to_string(),
                applies: true,
                command: format!("bun run {name}"),
                scope: crate::execution::selection::CheckScope::Full,
                resource_class: crate::config::project_settings::CheckResourceClass::Shared,
                verdict_environment_names: Vec::new(),
                verdict_executor_ids: None,
                config_error: None,
                verdict_platforms: Vec::new(),
                reuse_refusal: None,
                verdict_runtime: Vec::new(),
                memory_class: Default::default(),
            },
            format!("input-{name}"),
        )
    }

    /// The regression this exists for. A planner node's branch is rebased onto a
    /// new base, so its tree is byte-identical to that base's, but its recorded
    /// `base_commit` still points at the old one. The changed-file gate upstream
    /// therefore selects real, uncached review checks for a node that changed
    /// nothing (job 7d9755b2: seven files, three of them Rust). Nothing may be
    /// submitted for it.
    ///
    /// Note the shape of the assertion: the plan set is NOT empty. A gate that
    /// only refuses to launch when nothing is left uncached is exactly the bug,
    /// and would pass a test that fed it an empty plan set.
    #[test]
    fn a_tree_identical_to_its_base_launches_nothing_even_with_uncached_checks() {
        let uncached = vec![
            uncached_plan("rust-full"),
            uncached_plan("rust-lint"),
            uncached_plan("rust-windows-executor-stack"),
        ];

        let decision = turn_end_launch(uncached.clone(), true, false);

        match decision {
            TurnEndLaunch::Skip(TurnEndSkip::TreeMatchesBase(names)) => assert_eq!(
                names,
                vec!["rust-full", "rust-lint", "rust-windows-executor-stack"],
                "the skip names what it declined to run, for the operator's log"
            ),
            other => panic!("a zero-delta node must take no admission at all, got {other:?}"),
        }

        assert_eq!(
            turn_end_launch(uncached.clone(), true, true),
            TurnEndLaunch::Launch(uncached.clone()),
            "Workspace configuration can change while the code stays identical to base"
        );

        // Control: the same uncached plans on a node whose tree genuinely differs
        // still launch, unchanged. Without this, a gate that skipped everything
        // would also pass.
        assert_eq!(
            turn_end_launch(uncached.clone(), false, false),
            TurnEndLaunch::Launch(uncached),
            "a node that actually changed something still runs its checks"
        );
    }

    #[test]
    fn a_fully_cached_tree_launches_nothing() {
        assert_eq!(
            turn_end_launch(Vec::new(), false, false),
            TurnEndLaunch::Skip(TurnEndSkip::FullyCached)
        );
    }

    #[test]
    fn green_rides_along_passively_red_wakes() {
        let green = TurnCheckNotice::of("tree", &[outcome("rust", true, None, "")]);
        let red = TurnCheckNotice::of("tree", &[outcome("rust", false, None, "x")]);
        assert_eq!(notice_wake(None, &green), attention_push::Wake::Passive);
        assert_eq!(notice_wake(Some(&green), &red), attention_push::Wake::Wake);
        let legacy = TurnCheckNotice::parse(Some("sha256:old"));
        assert_eq!(
            notice_wake(Some(&legacy), &red),
            attention_push::Wake::Wake,
            "a stored notice without news cannot vouch that this one is unchanged"
        );
    }

    #[test]
    fn a_stored_notice_reads_back_and_a_legacy_fingerprint_is_its_state() {
        let notice = TurnCheckNotice {
            state: Some("sha256:a".to_string()),
            news: Some("sha256:b".to_string()),
            red: true,
        };
        assert_eq!(TurnCheckNotice::parse(Some(&notice.stored())), notice);
        assert_eq!(
            TurnCheckNotice::parse(Some("sha256:a")),
            TurnCheckNotice {
                state: Some("sha256:a".to_string()),
                ..TurnCheckNotice::default()
            }
        );
        assert_eq!(TurnCheckNotice::parse(None), TurnCheckNotice::default());
    }

    /// A test lane's complete red naming `failures` as (test, assertion). The
    /// panic line carries the run's thread id, which the signature skips.
    fn red_tests(thread: u32, failures: &[(&str, &str)]) -> CheckOutcome {
        let tests: Vec<_> = failures
            .iter()
            .map(|(id, assertion)| {
                serde_json::json!({
                    "id": id, "status": "failed",
                    "failureMessage": format!("thread '{id}' ({thread}) panicked at a.rs:1:\n{assertion}"),
                })
            })
            .collect();
        let names: Vec<_> = failures
            .iter()
            .map(|(id, _)| serde_json::json!({ "name": id }))
            .collect();
        let parsed: crate::execution::check_parsers::ParsedCheckResult =
            serde_json::from_value(serde_json::json!({
                "schemaVersion": 1, "complete": true, "selection": "full",
                "parser": "nextest", "passed": 5, "failed": failures.len(), "skipped": 0,
                "tests": tests, "failures": names,
            }))
            .unwrap();
        CheckOutcome {
            parsed: Some(parsed),
            ..outcome("rust-tests", false, None, "tail")
        }
    }

    /// cairn/6874, through the production seam. Each step is a wave on a new
    /// tree, as a base advance makes one, and every wake is consumed between
    /// waves as a roused builder's turn would. A wave whose failing tests and
    /// signatures match the last notice is delivered passively; a new red test,
    /// a moved signature, a recovered test and a full recovery each wake.
    #[tokio::test]
    async fn a_base_advance_with_the_same_failing_set_is_passive_and_any_change_wakes() {
        let db = cairn_core_base::storage::migrated_test_db("turn-check-news.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',6874,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','complete','builder',1,1);",
        )
        .await
        .unwrap();
        let uri = "cairn://p/proj/6874/1/builder/checks";
        let key = format!("turn-checks:{uri}");
        let lint = || outcome("lint", true, None, "");
        let green = || outcome("rust-tests", true, None, "");
        let warning = || {
            outcome(
                "pinned-lint",
                false,
                Some(CheckFailureKind::UnknownExecutorName),
                "Configuration error: Unknown executor.name 'old-lint'.",
            )
        };

        let steps: Vec<(&str, Vec<CheckOutcome>, attention_push::Wake)> = vec![
            (
                "first red",
                vec![red_tests(7, &[("a", "left: 1"), ("b", "left: 2")]), lint()],
                attention_push::Wake::Wake,
            ),
            (
                "base advance, same failing set",
                vec![red_tests(9, &[("b", "left: 2"), ("a", "left: 1")]), lint()],
                attention_push::Wake::Passive,
            ),
            (
                "another base advance, still the same",
                vec![red_tests(11, &[("a", "left: 1"), ("b", "left: 2")]), lint()],
                attention_push::Wake::Passive,
            ),
            (
                "a test newly red",
                vec![
                    red_tests(7, &[("a", "left: 1"), ("b", "left: 2"), ("c", "left: 3")]),
                    lint(),
                ],
                attention_push::Wake::Wake,
            ),
            (
                "a still-red test's signature moved",
                vec![
                    red_tests(7, &[("a", "left: 1"), ("b", "left: 9"), ("c", "left: 3")]),
                    lint(),
                ],
                attention_push::Wake::Wake,
            ),
            (
                "a red test recovered",
                vec![red_tests(7, &[("a", "left: 1"), ("c", "left: 3")]), lint()],
                attention_push::Wake::Wake,
            ),
            (
                "a configuration warning alone cannot recover a red",
                vec![warning()],
                attention_push::Wake::Passive,
            ),
            (
                "the lane recovered alongside the warning",
                vec![green(), lint(), warning()],
                attention_push::Wake::Wake,
            ),
            (
                "green after green with the same warning",
                vec![green(), lint(), warning()],
                attention_push::Wake::Passive,
            ),
        ];

        let mut trace = Vec::new();
        for (index, (label, outcomes, expected)) in steps.iter().enumerate() {
            let tree = format!("tree-{index}");
            let delivered = deliver_turn_check_outcomes(&db, "job", uri, &tree, "head", outcomes)
                .await
                .unwrap();
            trace.push(format!(
                "{label}: {:?} / {:?}",
                delivered.delivery, delivered.wake
            ));
            assert_ne!(
                delivered.delivery,
                TurnCheckDelivery::Suppress,
                "{label}: a new tree is always delivered, so /checks' notice stays current"
            );
            assert_eq!(
                delivered.wake,
                Some(*expected),
                "{label}; decisions so far:\n{}",
                trace.join("\n")
            );
            let pushes = attention_push::list_pending(&db, "job").await.unwrap();
            assert_eq!(
                pushes.len(),
                1,
                "{label}: the warning is deduplicated independently"
            );
            let warning_only = outcomes.len() == 1
                && outcomes[0].failure_kind == Some(CheckFailureKind::UnknownExecutorName);
            for push in pushes {
                if warning_only {
                    assert_eq!(push.key, format!("turn-checks-configuration:{uri}"));
                } else {
                    assert_eq!(push.key, key);
                }
                assert_eq!(push.wake, *expected);
                attention_push::stamp_delivered(
                    &db,
                    std::slice::from_ref(&push.id),
                    &format!("turn-{index}"),
                )
                .await
                .unwrap();
            }
        }
    }

    /// A notice supersedes an undelivered same-key push in place. An unchanged
    /// one arriving before the node read the first must not demote its wake.
    #[tokio::test]
    async fn an_unchanged_notice_keeps_an_unread_wake() {
        let db = cairn_core_base::storage::migrated_test_db("turn-check-unread.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',6874,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','complete','builder',1,1);",
        )
        .await
        .unwrap();
        let uri = "cairn://p/proj/6874/1/builder/checks";
        let red = || vec![red_tests(7, &[("a", "left: 1")])];
        let first = deliver_turn_check_outcomes(&db, "job", uri, "tree-1", "head", &red())
            .await
            .unwrap();
        assert_eq!(first.wake, Some(attention_push::Wake::Wake));
        let second = deliver_turn_check_outcomes(&db, "job", uri, "tree-2", "head", &red())
            .await
            .unwrap();
        assert_eq!(second.wake, Some(attention_push::Wake::Wake));
        let pending = attention_push::list_pending(&db, "job").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].wake, attention_push::Wake::Wake);
    }

    /// A wave that holds a lane on main's compile break and has no red is
    /// told to its node once, passively, under `turn-checks-held:`. The red
    /// notice's key, its fingerprint and its unread wake are untouched, an
    /// unchanged hold on a new tree is not told again, and a hold citing new
    /// evidence is.
    #[tokio::test]
    async fn a_held_wave_is_told_once_passively_without_touching_the_red_notice() {
        use crate::execution::checks_base_compile::store::{
            self, HoldEvidence, HoldKey, HoldOrigin,
        };
        let db = cairn_core_base::storage::migrated_test_db("turn-check-held.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',8940,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','running','builder',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','job','completed',1,1),('a2','job','completed',1,1);",
        )
        .await
        .unwrap();
        let uri = "cairn://p/proj/8940/1/builder/checks";
        let red_key = format!("turn-checks:{uri}");
        let held_key = format!("turn-checks-held:{uri}");
        async fn hold(db: &LocalDb, commit: &str, attempt: &str, observation: &str) {
            let key = HoldKey {
                job_id: "job".into(),
                sealed_commit: commit.into(),
                attempt_id: attempt.into(),
                check_name: "rust-tests".into(),
            };
            let evidence = HoldEvidence {
                project_id: "p".into(),
                input_hash: "input-rust-tests".into(),
                origin: HoldOrigin::Admission,
                merge_base: "base".into(),
                observed_commit: "base".into(),
                fingerprint_json: r#"{"crates":["cairn-core"],"diagnostics":[]}"#.into(),
                observation_id: observation.into(),
                observation_uri: format!("cairn://p/proj/check-observations/{observation}"),
                incident_uri: None,
            };
            assert!(store::settle(db, key, evidence, 10).await.unwrap());
        }
        let held_wave = || {
            vec![
                outcome(
                    "rust-tests",
                    false,
                    Some(CheckFailureKind::BaseCompileHeld),
                    "Held by main: cairn-core",
                ),
                outcome("lint", true, None, ""),
            ]
        };

        let red = deliver_turn_check_outcomes(
            &db,
            "job",
            uri,
            "tree-red",
            "commit-red",
            &[red_tests(7, &[("a", "left: 1")])],
        )
        .await
        .unwrap();
        assert_eq!(red.wake, Some(attention_push::Wake::Wake));
        let red_fingerprint = attention_push::latest_push_fingerprint(&db, "job", &red_key)
            .await
            .unwrap();

        hold(&db, "commit-1", "a1", "obs-1").await;
        let first =
            deliver_turn_check_outcomes(&db, "job", uri, "tree-1", "commit-1", &held_wave())
                .await
                .unwrap();
        assert_eq!(first.delivery, TurnCheckDelivery::Deliver("held"));
        assert_eq!(first.wake, Some(attention_push::Wake::Passive));
        assert!(!first.any_genuine_failed);
        assert_eq!(
            attention_push::latest_push_fingerprint(&db, "job", &red_key)
                .await
                .unwrap(),
            red_fingerprint,
            "a hold never rewrites the red notice's identity"
        );
        let mut pending: Vec<_> = attention_push::list_pending(&db, "job")
            .await
            .unwrap()
            .into_iter()
            .map(|push| (push.key, push.wake))
            .collect();
        pending.sort();
        assert_eq!(
            pending,
            vec![
                (held_key.clone(), attention_push::Wake::Passive),
                (red_key.clone(), attention_push::Wake::Wake),
            ],
            "the unread red keeps its wake beside the passive hold"
        );

        // The same hold, sealed on a new tree after the node read it.
        for push in attention_push::list_pending(&db, "job").await.unwrap() {
            attention_push::stamp_delivered(&db, std::slice::from_ref(&push.id), "turn-1")
                .await
                .unwrap();
        }
        let again =
            deliver_turn_check_outcomes(&db, "job", uri, "tree-2", "commit-1", &held_wave())
                .await
                .unwrap();
        assert_eq!(
            (again.delivery, again.wake),
            (TurnCheckDelivery::Suppress, None)
        );
        assert!(attention_push::list_pending(&db, "job")
            .await
            .unwrap()
            .is_empty());

        // A hold citing another observation of main is news, still passive.
        hold(&db, "commit-2", "a2", "obs-2").await;
        let moved =
            deliver_turn_check_outcomes(&db, "job", uri, "tree-3", "commit-2", &held_wave())
                .await
                .unwrap();
        assert_eq!(
            (moved.delivery, moved.wake),
            (
                TurnCheckDelivery::Deliver("held"),
                Some(attention_push::Wake::Passive)
            )
        );
    }

    /// The wake predicate. Only a red the agent's own change owns counts; an
    /// infrastructure failure and a suppression are both facts about Cairn.
    #[test]
    fn only_a_verdict_about_the_change_is_a_genuine_failure() {
        assert!(outcome("rust", false, Some(CheckFailureKind::Killed), "oom").is_genuine_failure());
        for kind in [
            CheckFailureKind::TimedOut,
            CheckFailureKind::SpawnError,
            CheckFailureKind::RunnerError,
        ] {
            assert!(
                !outcome("rust", false, Some(kind), "sccache died").is_genuine_failure(),
                "{kind:?} is a failure inside Cairn, not a verdict"
            );
        }
    }

    /// cairn/4820, as a pure function: every shape a non-verdict lane arrives in
    /// beside a fixed genuine red and pass hashes to one identity.
    #[test]
    fn a_fixed_genuine_red_hides_every_non_verdict_shape() {
        let with = |lane: Option<CheckOutcome>| {
            let mut outcomes = vec![
                outcome("rust-tests", false, None, "6 of 12 failed"),
                outcome("lint", true, None, ""),
            ];
            outcomes.extend(lane);
            turn_check_fingerprint("tree", &outcomes).unwrap()
        };
        let absent = with(None);
        let non_verdict_kinds = [
            CheckFailureKind::TimedOut,
            CheckFailureKind::RunnerError,
            CheckFailureKind::SpawnError,
        ];
        for kind in non_verdict_kinds {
            assert_eq!(
                with(Some(outcome("windows", false, Some(kind), "died"))),
                absent,
                "a fresh {kind:?} lane must not move identity"
            );
            assert_eq!(
                with(Some(suppressed("windows", kind, "died"))),
                absent,
                "a lane suppressed with stored kind {kind:?} must not move identity"
            );
        }
        // A suppression carries no verdict whatever its stored row claimed.
        assert_eq!(
            with(Some(CheckOutcome {
                suppressed_after: Some(3),
                ..outcome("windows", false, None, "")
            })),
            absent
        );
    }

    #[test]
    fn genuine_lane_appearance_and_flip_move_identity() {
        let red = || outcome("rust", false, None, "assertion A");
        let fp = |outcomes: &[CheckOutcome]| turn_check_fingerprint("tree", outcomes).unwrap();

        // A lane recovering from infrastructure to a real pass is a new verdict.
        assert_ne!(
            fp(&[
                red(),
                outcome("lint", false, Some(CheckFailureKind::Infrastructure), ""),
            ]),
            fp(&[red(), outcome("lint", true, None, "")])
        );
        // A genuine failure's kind is not identity: killed and ordinary are one red.
        assert_eq!(
            fp(&[red()]),
            fp(&[outcome(
                "rust",
                false,
                Some(CheckFailureKind::Killed),
                "OOM"
            )])
        );
    }

    /// The parent's infrastructure signal hears about a lane that ran into the
    /// substrate on this wave, and about neither suppression shape, so it no
    /// longer depends on which gate did the suppressing.
    #[test]
    fn only_a_fresh_substrate_failure_is_parent_infrastructure_news() {
        let red = || outcome("rust-tests", false, None, "6 of 12 failed");
        assert!(reports_fresh_infrastructure(&[
            red(),
            outcome(
                "windows",
                false,
                Some(CheckFailureKind::Infrastructure),
                "no machine"
            ),
        ]));
        assert!(reports_fresh_infrastructure(&[outcome(
            "windows",
            false,
            Some(CheckFailureKind::Capacity),
            "no room"
        )]));
        // Suppressed at submission: present, carrying the stored infrastructure kind.
        assert!(!reports_fresh_infrastructure(&[
            red(),
            suppressed("windows", CheckFailureKind::Infrastructure, "no machine"),
        ]));
        // A genuine failure is the author's news, not the operator's.
        assert!(!reports_fresh_infrastructure(&[outcome(
            "rust",
            false,
            Some(CheckFailureKind::Killed),
            "OOM"
        )]));
    }

    /// An all-non-verdict suite must keep an identity: `None` is the fail-open
    /// answer and would deliver every wave, defeating its passive dampening.
    #[test]
    fn an_all_non_verdict_suite_still_has_an_identity() {
        let infrastructure = [outcome(
            "windows",
            false,
            Some(CheckFailureKind::Infrastructure),
            "no machine",
        )];
        let capacity = [suppressed("windows", CheckFailureKind::Capacity, "no room")];
        let first = turn_check_fingerprint("tree", &infrastructure);
        assert!(first.is_some());
        assert_eq!(first, turn_check_fingerprint("tree", &capacity));
        assert_ne!(first, turn_check_fingerprint("tree-2", &capacity));
        assert_eq!(
            notice_wake(None, &TurnCheckNotice::of("tree", &infrastructure)),
            attention_push::Wake::Passive
        );
    }

    #[test]
    fn short_id_never_panics_on_a_short_string() {
        assert_eq!(short_id("abcd"), "abcd");
    }
    /// cairn/6422: a cancelled lane holds no verdict and writes no row, so the
    /// wave names it. While the runner is stopping, a lane that ended with no
    /// verdict and no recorded observation is the stop's casualty too; a lane
    /// waiting on its own cause (never placed, held by the breaker) is not.
    #[test]
    fn a_waves_cancelled_lanes_are_named_and_a_runner_stop_claims_its_rowless_no_verdicts() {
        let names = [
            "passed",
            "red",
            "cancelled",
            "lost",
            "unplaceable",
            "held",
            "base-held",
        ];
        let plans: Vec<_> = names.iter().map(|name| uncached_plan(name)).collect();
        let mut cancelled = outcome("cancelled", false, Some(CheckFailureKind::Cancelled), "");
        cancelled.not_recorded = Some("cancelled: Cairn's runner is stopping".into());
        let mut lost = outcome("lost", false, Some(CheckFailureKind::Infrastructure), "");
        lost.not_recorded = Some("review group persistence task failed: task was cancelled".into());
        let mut held = outcome("held", false, Some(CheckFailureKind::Infrastructure), "");
        held.suppressed_after = Some(3);
        let outcomes = vec![
            outcome("passed", true, None, ""),
            outcome("red", false, None, "assertion failed"),
            cancelled,
            lost,
            outcome(
                "unplaceable",
                false,
                Some(CheckFailureKind::NotPlaceable),
                "",
            ),
            held,
            CheckOutcome::base_compile_held("base-held".into(), "Held by main".into()),
        ];

        let running = cancelled_lanes(&plans, &outcomes, false);
        assert_eq!(
            running,
            vec![CancelledLane {
                name: "cancelled".into(),
                input_hash: "input-cancelled".into(),
                cause: "Cairn's runner is stopping".into(),
            }]
        );

        let stopping = cancelled_lanes(&plans, &outcomes, true);
        assert_eq!(
            stopping
                .iter()
                .map(|lane| (lane.name.as_str(), lane.input_hash.as_str()))
                .collect::<Vec<_>>(),
            vec![("cancelled", "input-cancelled"), ("lost", "input-lost")],
        );
        assert_eq!(stopping[1].cause, "Cairn's runner is stopping");

        assert!(cancelled_lanes(&plans[..2], &outcomes[..2], true).is_empty());
    }

    /// A wave with a cancelled lane is never `completed`. One the runner's stop
    /// cut short is owed a fresh wave at the next boot; one cancelled for any
    /// other cause names its lanes and leaves them to the next wave.
    #[test]
    fn a_wave_with_cancelled_lanes_never_settles_completed() {
        let lanes = [
            CancelledLane {
                name: "rust-lint".into(),
                input_hash: "a".into(),
                cause: "Cairn's runner is stopping".into(),
            },
            CancelledLane {
                name: "rust-tests".into(),
                input_hash: "b".into(),
                cause: "Cairn's runner is stopping".into(),
            },
        ];

        let (state, reason) = TurnEndDisposition::LanesCancelled {
            reason: lanes_cancelled_reason(&lanes, 14, true),
            by_runner_stop: true,
        }
        .terminal();
        assert_eq!(state, "failed");
        assert!(reason.starts_with(RUNNER_STOP_CANCELLED_REASON), "{reason}");
        assert!(attempt_interrupted_by_restart(state, Some(&reason)));

        let (state, reason) = TurnEndDisposition::LanesCancelled {
            reason: lanes_cancelled_reason(&lanes[..1], 14, false),
            by_runner_stop: false,
        }
        .terminal();
        assert_eq!(state, "cancelled");
        assert!(!attempt_interrupted_by_restart(state, Some(&reason)));

        assert!(attempt_interrupted_by_restart(
            "failed",
            Some(RESTART_INTERRUPTED_REASON)
        ));
        let (state, reason) = TurnEndDisposition::CompletedWithDelivery.terminal();
        assert!(!attempt_interrupted_by_restart(state, Some(&reason)));
        assert!(!attempt_interrupted_by_restart(
            "failed",
            Some("an inner error")
        ));
    }
}

#[cfg(test)]
#[path = "checks_turn_end_lifecycle_tests.rs"]
mod lifecycle_tests;

#[cfg(test)]
#[path = "checks_turn_end_requests_tests.rs"]
mod requests_tests;
