//! The gate sweep: the authoritative evaluation of every held execution, and
//! `release`, the one door from held to running.
//!
//! ## The sweep is authoritative; events are hints
//!
//! Every predicate is level-resolvable, so the sweep can answer "may this
//! execution start?" from the database alone. It runs in a loop of its own,
//! [`super::pulse::run_gate_sweep_loop`], the only production sweeper, so two
//! passes never overlap and nothing else waits on one. The satisfying
//! transitions — an issue resolving, a PR merging, an artifact confirming, a
//! check observation landing or a request acceptance/completion — call [`notify_gate_evidence_changed`], which
//! only shortens the wait: a dropped notification costs one tick of latency,
//! never a stranded execution.
//!
//! ## Release is exactly once, and it is the launch's second half
//!
//! [`release`] does, in ONE write transaction, the guarded `released_at`
//! update, job creation, and the status recompute. The window between the
//! first two is the trap: an execution with `released_at` set and no jobs is
//! what the projection reads as `complete`. A caller that loses the guard
//! returns having done nothing, so concurrent sweeps, a notifier batch racing
//! the tick, and a manual release cannot start one execution twice. After the
//! commit it emits and enqueues `AdvanceDag` for the SAME execution row,
//! through the durable outbox so a restart cannot lose it. A release never
//! creates an execution.
//!
//! The advance's claim (`pending -> running`) and the job's first run are two
//! more commits with branch preparation between them. A host that stops in
//! that gap leaves a claim with no turn and no run; boot reconciliation
//! (`runs::queries::reconcile_stale_runs`) returns it to pending and advances
//! the execution again.
//!
//! Authored gates only decide when jobs are created. The run queue decides
//! which released executions may run.
//!
//! ## Foreclosure holds and wakes
//!
//! A predicate that can never become true does not cancel or release its
//! execution: judgment belongs to whoever filed it. The gate latches
//! `foreclosed_at`, and the filing thread (resolved as a child issue's
//! coordinator) gets one message keyed `gate:{gate_id}` naming the two exits.
//!
//! The latch and the delivery are separate facts. A filer can be unaddressable
//! at the moment the gate forecloses (a thread session established but not yet
//! run), so delivery is pending until the foreclosure message exists: every
//! sweep retries a foreclosed gate whose message is missing. The message row,
//! whose id is derived from the gate, is the exactly-once record. The push that
//! wakes the filer is not: dismissing a pending notification deletes the push,
//! and must not re-arm the wake.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use cairn_db::turso::params;
use cairn_workflow::gates::store::{
    latch_foreclosure_conn, list_gates_conn, list_gates_for_executions_conn,
    list_held_executions_conn, list_waiting_gate_predicates_conn, record_outcome_conn,
    release_execution_conn, HeldExecution,
};
use tokio::sync::mpsc;

use super::authoring::gate_vocabulary;
use super::vocabulary::{GateContext, GateOutcome, GateVocabulary};
use crate::messages::queued::DeliveryUrgency;
use crate::models::ExecutionGate;
use crate::orchestrator::Orchestrator;
use crate::routes::TriggerClause;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};

static NOTIFY: OnceLock<Mutex<Option<mpsc::UnboundedSender<()>>>> = OnceLock::new();

fn notifier() -> &'static Mutex<Option<mpsc::UnboundedSender<()>>> {
    NOTIFY.get_or_init(|| Mutex::new(None))
}

/// Say that evidence a gate might read has changed.
///
/// A hint, not a delivery: it carries nothing, routes nowhere, and a host with
/// no sweep installed drops it. Whatever it would have released, the sweep
/// loop's next tick releases anyway.
pub fn notify_gate_evidence_changed() {
    if let Ok(sender) = notifier().lock() {
        if let Some(sender) = sender.as_ref() {
            let _ = sender.send(());
        }
    }
}

/// Install the nudge channel and start the sweep loop that drains it.
/// Installed beside the scheduler, so only a host that can run executions can
/// release one.
pub(crate) fn install_sweep_notifier(orch: Orchestrator) {
    let (tx, rx) = mpsc::unbounded_channel();
    if let Ok(mut sender) = notifier().lock() {
        *sender = Some(tx);
    }
    // Workflow, session recovery and merge-status writers share one
    // post-commit hint channel when admission evidence changes.
    cairn_db::admission_hint::install(notify_gate_evidence_changed);
    cairn_common::task::spawn(super::pulse::run_gate_sweep_loop(
        orch,
        rx,
        super::pulse::SweepLoopConfig::default(),
    ));
}

/// Why a held execution was released.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReleaseCause {
    /// Every authored gate resolved true.
    Satisfied,
    /// Someone decided not to wait. Carries the acting principal, serialized,
    /// which is recorded on the row and renders the release as an override.
    Override { principal: serde_json::Value },
    /// The last authored gate was patched off, so nothing it wrote is left to
    /// wait on.
    GatesRemoved,
}

/// What a release attempt did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReleaseOutcome {
    /// This caller released it; its jobs exist.
    Released,
    /// Nothing to release: already released, superseded, its issue resolved,
    /// or its authored gates do not license the cause.
    NotHeld,
}

impl ReleaseOutcome {
    pub fn released(&self) -> bool {
        matches!(self, Self::Released)
    }
}

/// What one sweep did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    /// Released executions, in release order.
    pub released: Vec<String>,
    /// Gates this sweep latched as foreclosed.
    pub foreclosed: Vec<String>,
    /// Held executions the pass evaluated.
    pub evaluated: usize,
    /// Those whose authored gates all allowed them to start.
    pub candidates: usize,
    /// Authored gates resolved this pass, by fact and outcome (`satisfied`,
    /// `refuted`, `no_evidence`, `foreclosed`).
    pub clauses: BTreeMap<(String, &'static str), usize>,
    /// What the pass did with conditions on pending asks.
    pub asks: super::ask_conditions::AskSweepReport,
    /// Where the pass's run queue settle spent its time.
    pub queue: crate::execution::queue::SettleTimings,
}

/// Evaluate every held execution in every open database, as of now.
pub async fn sweep(orch: &Orchestrator) -> Result<SweepReport, String> {
    sweep_at(orch, orch.services.clock.now()).await
}

pub async fn sweep_at(orch: &Orchestrator, now: i64) -> Result<SweepReport, String> {
    sweep_with(orch, &gate_vocabulary(), now).await
}

/// [`sweep_at`] through an explicit vocabulary, so a test can pin one fact's
/// coordinate while every other part of the sweep runs for real.
pub(crate) async fn sweep_with(
    orch: &Orchestrator,
    vocabulary: &GateVocabulary,
    now: i64,
) -> Result<SweepReport, String> {
    // An owed recovery's deadline rides this timer. First, so a part of the
    // pass that fails below cannot keep a lapsed failure from opening.
    crate::notifications::open_lapsed_recoveries(orch, now).await;
    crate::notifications::parent_wakes::deliver_due(orch, now).await;
    // A move's notices a restart cut off after it committed.
    crate::threads::moves::deliver_pending_move_notices(orch).await;
    crate::orchestrator::wakes::recover_held_work(orch, now).await?;
    let mut report = SweepReport::default();
    let mut held = Vec::new();
    for (db_index, db) in orch.db.all_dbs().await.into_iter().enumerate() {
        let listed = db
            .read(|conn| Box::pin(async move { held_with_gates_conn(conn).await }))
            .await
            .map_err(|error| format!("failed to list held executions: {error}"))?;
        held.extend(
            listed
                .into_iter()
                .map(|(execution, gates)| (db_index, db.clone(), execution, gates)),
        );
    }
    held.sort_by(|(a_db, _, a, _), (b_db, _, b, _)| {
        (
            a.held_since,
            a_db,
            a.issue_number.is_none(),
            a.issue_number,
            a.seq,
            &a.execution_id,
        )
            .cmp(&(
                b.held_since,
                b_db,
                b.issue_number.is_none(),
                b.issue_number,
                b.seq,
                &b.execution_id,
            ))
    });
    report.evaluated = held.len();
    let held_ids: HashSet<String> = held
        .iter()
        .map(|(_, _, execution, _)| execution.execution_id.clone())
        .collect();
    let mut candidates = Vec::new();
    for (_, db, execution, gates) in held {
        // One execution whose evidence cannot be read must not hold up the
        // rest of the burst behind it.
        match resolve_gates(orch, &db, vocabulary, &execution, &gates, now).await {
            Ok(resolved) => {
                orch.sweep_pulse
                    .note_evaluated(&execution.execution_id, now);
                for (fact, outcome) in resolved.outcomes {
                    *report.clauses.entry((fact, outcome)).or_default() += 1;
                }
                report.foreclosed.extend(resolved.evaluation.foreclosed);
                if resolved.all_satisfied {
                    candidates.push(Candidate {
                        db,
                        execution,
                        gates_moved: resolved.gates_moved,
                    });
                } else if resolved.gates_moved {
                    announce_gates_moved(orch, &db, &execution.execution_id).await;
                }
            }
            Err(error) => log::error!(
                "gate sweep could not evaluate held execution {}: {error}",
                execution.execution_id
            ),
        }
    }
    report.candidates = candidates.len();
    release_candidates(orch, &candidates, now, &mut report).await;
    report.queue = crate::execution::queue::settle_timed(orch).await?.1;
    if let Err(error) = crate::execution::placement::jobs::sweep(orch).await {
        log::warn!("queue placement sweep: {error}");
    }
    // A released or superseded execution is no longer listed held, so its
    // stamp goes with this pass.
    orch.sweep_pulse.retain_evaluated(&held_ids);
    // Conditions on pending asks (deferred approvals) resolve through the same
    // vocabulary in the same pass; there is no second sweeper.
    report.asks = super::ask_conditions::sweep_ask_conditions(orch, vocabulary, now).await;
    // A headline's authored expiry rides the same timer.
    crate::threads::headlines::announce_expired(now).await;
    Ok(report)
}

/// A held execution whose authored gates all allow it to start this pass.
struct Candidate {
    db: Arc<LocalDb>,
    execution: HeldExecution,
    /// Evaluating it recorded a new outcome or foreclosure.
    gates_moved: bool,
}

async fn release_candidates(
    orch: &Orchestrator,
    candidates: &[Candidate],
    now: i64,
    report: &mut SweepReport,
) {
    for candidate in candidates {
        let id = &candidate.execution.execution_id;
        match release_in(orch, &candidate.db, id, ReleaseCause::Satisfied, now).await {
            Ok(ReleaseOutcome::Released) => report.released.push(id.clone()),
            Ok(ReleaseOutcome::NotHeld) => {
                if candidate.gates_moved {
                    announce_gates_moved(orch, &candidate.db, id).await;
                }
            }
            Err(error) => log::error!("gate sweep could not release {id}: {error}"),
        }
    }
}

/// What evaluating one held execution found.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Evaluation {
    /// This evaluation released the execution.
    pub released: bool,
    /// Gates this evaluation latched as foreclosed.
    pub foreclosed: Vec<String>,
    /// The census phrase of each gate still unmet, with its evidence state.
    pub waiting: Vec<String>,
}

/// Evaluate one execution now, releasing it if every gate is already true.
///
/// Creation-time evaluation: a gate filed after something that has already
/// happened releases at once rather than waiting for an event long past. Also
/// what a gate patch calls. An execution that is not held evaluates to nothing.
pub async fn evaluate_execution(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<Evaluation, String> {
    evaluate_execution_at(orch, execution_id, orch.services.clock.now()).await
}

pub(crate) async fn evaluate_execution_at(
    orch: &Orchestrator,
    execution_id: &str,
    now: i64,
) -> Result<Evaluation, String> {
    let db = crate::execution::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let wanted = execution_id.to_string();
    let held = db
        .read(|conn| Box::pin(async move { list_held_executions_conn(conn).await }))
        .await
        .map_err(|error| format!("failed to list held executions: {error}"))?
        .into_iter()
        .find(|held| held.execution_id == wanted);
    match held {
        Some(held) => evaluate_held(orch, &db, &gate_vocabulary(), &held, now).await,
        None => Ok(Evaluation::default()),
    }
}

async fn gates_of(db: &LocalDb, execution_id: &str) -> Result<Vec<ExecutionGate>, String> {
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move { list_gates_conn(conn, &execution_id).await })
    })
    .await
    .map_err(|error| format!("failed to list gates: {error}"))
}

async fn evaluate_held(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    vocabulary: &GateVocabulary,
    execution: &HeldExecution,
    now: i64,
) -> Result<Evaluation, String> {
    let gates = gates_of(db, &execution.execution_id).await?;
    evaluate_gates(orch, db, vocabulary, execution, &gates, now).await
}

/// Every held execution in one database, each with its gates in authored
/// order: one listing and one gate read (per `IN_LIST_CHUNK` executions) for
/// the pass, however many are held. A gate patched after this read is decided
/// against the gates as stored by `release_conn`, as for any stale list.
async fn held_with_gates_conn(
    conn: &crate::storage::TrackedConnection,
) -> DbResult<Vec<(HeldExecution, Vec<ExecutionGate>)>> {
    let held = list_held_executions_conn(conn).await?;
    let ids: Vec<String> = held
        .iter()
        .map(|execution| execution.execution_id.clone())
        .collect();
    let mut gates = list_gates_for_executions_conn(conn, &ids).await?;
    Ok(held
        .into_iter()
        .map(|execution| {
            let listed = gates.remove(&execution.execution_id).unwrap_or_default();
            (execution, listed)
        })
        .collect())
}

/// Resolve `gates` — the list as this evaluation READ it, which a concurrent
/// gate patch may already have replaced — and release when every one of them
/// is satisfied. A stale list can only propose a release; [`release_conn`]
/// decides it against the gates as stored.
async fn evaluate_gates(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    vocabulary: &GateVocabulary,
    execution: &HeldExecution,
    gates: &[ExecutionGate],
    now: i64,
) -> Result<Evaluation, String> {
    let Resolved {
        mut evaluation,
        all_satisfied,
        gates_moved,
        ..
    } = resolve_gates(orch, db, vocabulary, execution, gates, now).await?;
    if all_satisfied {
        match release_in(
            orch,
            db,
            &execution.execution_id,
            ReleaseCause::Satisfied,
            now,
        )
        .await?
        {
            ReleaseOutcome::Released => evaluation.released = true,
            ReleaseOutcome::NotHeld => {}
        }
    }
    // A release announces itself through `announce_release`.
    if gates_moved && !evaluation.released {
        announce_gates_moved(orch, db, &execution.execution_id).await;
    }
    Ok(evaluation)
}

/// What resolving one held execution's authored gates found, before anyone
/// decides whether it starts.
struct Resolved {
    evaluation: Evaluation,
    /// Every authored gate allows it: a candidate for release.
    all_satisfied: bool,
    /// A new outcome or foreclosure was recorded.
    gates_moved: bool,
    /// Each authored gate resolved, as `(fact, outcome)`: a gate counts as
    /// satisfied only once its tenet decision, if any, is delivered.
    outcomes: Vec<(String, &'static str)>,
}

/// A newly recorded outcome or foreclosure changes what the gate census on
/// this issue's row says, and nothing else would tell the issue list.
async fn announce_gates_moved(orch: &Orchestrator, db: &LocalDb, execution_id: &str) {
    let change =
        crate::notify::execution_gates_db_change_for_execution(db, execution_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
}

/// Resolve `gates` and record what each says, latching satisfactions and
/// foreclosures. Releases nothing: that is [`evaluate_gates`]' step for one
/// execution and [`release_candidates`]' for a sweep pass.
async fn resolve_gates(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    vocabulary: &GateVocabulary,
    execution: &HeldExecution,
    gates: &[ExecutionGate],
    now: i64,
) -> Result<Resolved, String> {
    let ctx = GateContext::new(orch, now);
    let mut evaluation = Evaluation::default();
    let mut all_satisfied = true;
    let mut gates_moved = false;
    let mut outcomes = Vec::new();
    for gate in gates {
        if gate.is_satisfied() {
            continue;
        }
        let clause: TriggerClause = match serde_json::from_str(&gate.predicate_json) {
            Ok(clause) => clause,
            Err(error) => {
                all_satisfied = false;
                log::error!("gate {} has an unreadable predicate: {error}", gate.id);
                continue;
            }
        };
        let outcome = match vocabulary.resolve(&ctx, &clause).await {
            Ok(outcome) => outcome,
            Err(error) => {
                all_satisfied = false;
                log::warn!("gate {} could not be resolved: {error}", gate.id);
                continue;
            }
        };
        // An approved tenet's decision reaches the issue before the work it
        // releases starts, and before the gate latches: a latched gate is not
        // resolved again, so a failed delivery here must leave it unlatched.
        if outcome == GateOutcome::Satisfied {
            if let Err(error) = deliver_tenet_decision(orch, db, execution, &clause, now).await {
                all_satisfied = false;
                log::warn!(
                    "gate {} holds until its tenet's decision is delivered: {error}",
                    gate.id
                );
                continue;
            }
        }
        gates_moved |= record_outcome(db, gate, outcome, now).await?;
        let fact = clause
            .get("fact")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        if outcome == GateOutcome::Satisfied {
            outcomes.push((fact, outcome.as_str()));
            continue;
        }
        all_satisfied = false;
        evaluation.waiting.push(format!(
            "{} ({})",
            vocabulary.render(&clause),
            outcome.evidence_phrase()
        ));
        let mut latched_now = false;
        let reason = match &gate.foreclosed_reason {
            Some(reason) if gate.is_foreclosed() => Some(reason.clone()),
            _ if gate.is_foreclosed() => Some("it can never be satisfied".to_string()),
            _ => match vocabulary.foreclosed(&ctx, &clause).await {
                Ok(Some(reason)) => {
                    latched_now = latch_foreclosure(db, gate, &reason, now).await?;
                    gates_moved |= latched_now;
                    if latched_now {
                        evaluation.foreclosed.push(gate.id.clone());
                    }
                    Some(reason)
                }
                Ok(None) => None,
                Err(error) => {
                    log::warn!("gate {} foreclosure could not be read: {error}", gate.id);
                    None
                }
            },
        };
        outcomes.push((
            fact,
            if reason.is_some() {
                "foreclosed"
            } else {
                outcome.as_str()
            },
        ));
        if let Some(reason) = reason {
            let rendered = vocabulary.render(&clause);
            deliver_foreclosure(
                orch,
                db,
                execution,
                gate,
                gates,
                &rendered,
                &reason,
                latched_now,
            )
            .await?;
        }
    }

    Ok(Resolved {
        evaluation,
        all_satisfied,
        gates_moved,
        outcomes,
    })
}

/// For a satisfied `tenet_verdict` gate, the approved choice as a comment on
/// the held issue, written once per tenet and issue.
async fn deliver_tenet_decision(
    orch: &Orchestrator,
    db: &LocalDb,
    execution: &HeldExecution,
    clause: &TriggerClause,
    now: i64,
) -> Result<(), String> {
    let is_tenet = clause.get("fact").and_then(serde_json::Value::as_str)
        == Some(crate::tenets::TENET_GATE_FACT);
    let (true, Some(issue_id)) = (is_tenet, execution.issue_id.as_deref()) else {
        return Ok(());
    };
    if crate::tenets::ensure_decision_comment(db, clause, issue_id, now).await? {
        orch.notifier.emit_change("comments");
    }
    Ok(())
}

/// Record a gate's newest resolution, latching satisfaction, and report whether
/// it wrote. Skips the write when nothing would change, so a quiet gate costs a
/// read per tick, not a write.
async fn record_outcome(
    db: &LocalDb,
    gate: &ExecutionGate,
    outcome: GateOutcome,
    now: i64,
) -> Result<bool, String> {
    let satisfied_at = (outcome == GateOutcome::Satisfied).then_some(now);
    if satisfied_at.is_none() && gate.last_outcome.as_deref() == Some(outcome.as_str()) {
        return Ok(false);
    }
    let gate_id = gate.id.clone();
    db.write(|conn| {
        let gate_id = gate_id.clone();
        Box::pin(async move {
            record_outcome_conn(conn, &gate_id, outcome.as_str(), satisfied_at).await
        })
    })
    .await
    .map(|()| true)
    .map_err(|error| format!("failed to record gate outcome: {error}"))
}

/// Release a held execution: the second half of a launch, applied to the row
/// that already exists. The execution queue's caps are decided here too,
/// Authored-gate release does not bypass the run queue.
pub async fn release(
    orch: &Orchestrator,
    execution_id: &str,
    cause: ReleaseCause,
) -> Result<ReleaseOutcome, String> {
    let db = crate::execution::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    release_in(orch, &db, execution_id, cause, orch.services.clock.now()).await
}

async fn release_in(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    cause: ReleaseCause,
    now: i64,
) -> Result<ReleaseOutcome, String> {
    let defaults = crate::execution::creation::project_default_branches(&orch.config_dir);
    let execution = execution_id.to_string();
    let outcome = db
        .write(|conn| {
            let defaults = defaults.clone();
            let execution_id = execution.clone();
            let cause = cause.clone();
            Box::pin(
                async move { release_conn(conn, &*defaults, &execution_id, now, &cause).await },
            )
        })
        .await
        .map_err(|error| format!("failed to release execution {execution_id}: {error}"))?;
    match outcome {
        ConnRelease::Released(released) => {
            log::info!("released held execution {execution_id} ({cause:?})");
            announce_release(orch, db, execution_id, released).await;
            Ok(ReleaseOutcome::Released)
        }
        ConnRelease::NotHeld => Ok(ReleaseOutcome::NotHeld),
    }
}

/// What a committed release did, for the post-commit tail.
#[derive(Debug, Clone)]
pub(crate) struct Released {
    issue_id: Option<String>,
    /// Executions a `pending` release took the attempt from, each owing the
    /// phase-2 agent stop a normal launch performs after its fence commits.
    supersessions: Vec<crate::execution::canonical::Supersession>,
}

/// The post-commit tail of a release — the same tail a fresh launch has: stop
/// the agents its fence froze, emit, then enqueue `AdvanceDag` for the
/// released row.
pub(crate) async fn announce_release(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    released: Released,
) {
    let Released {
        issue_id,
        supersessions,
    } = released;
    crate::execution::recipe::stop_superseded_agents(orch, &supersessions);
    if let Err(error) = crate::execution::queue::settle(orch).await {
        log::error!("could not settle queue after release {execution_id}: {error}");
    }
    let execution_change =
        crate::notify::execution_db_change_for_id(db, execution_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", execution_change);
    for change in crate::notify::job_db_changes_for_execution(db, execution_id, "insert").await {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    // Durable, because the release has already committed jobs that nothing
    // else will claim: a host that stops before this advance runs replays it
    // from the outbox at its next start.
    if let Err(error) = crate::workflow_host::runtime(orch)
        .enqueue_advance(execution_id)
        .await
    {
        log::error!("Could not persist the advance of released execution {execution_id}: {error}");
        if let Some(tx) = orch.effect_tx.as_ref() {
            let _ = tx.send(crate::effects::types::WorkflowEffect::AdvanceDag {
                execution_id: execution_id.to_string(),
                outbox_entry_id: None,
            });
        }
    }
    if let Some(issue_id) = issue_id {
        orch.invalidate_sidebar_active_issues();
        orch.wake_for_issue(&issue_id).await;
    }
}

/// What the transactional half of a release did.
#[derive(Debug)]
pub(crate) enum ConnRelease {
    /// This caller released it and must run [`announce_release`] after the
    /// commit.
    Released(Released),
    /// This caller may not release it, and owns nothing.
    NotHeld,
}

/// The transactional half of a release, inside the caller's write.
/// [`ConnRelease::NotHeld`] means this caller may not release it — already
/// released, superseded, its issue resolved, or its CURRENT authored gates do
/// not license `cause` — so it owns nothing and mints nothing.
///
/// A `pending` execution — a held next attempt — takes the attempt HERE: the
/// same supersede a normal launch performs at insert, run against whatever
/// owns the attempt now, then promotion into the canonical slot, both before
/// its jobs exist. If the attempt it was filed to follow has finished
/// meanwhile, that is a supersession of a finished execution and fences
/// nothing live.
///
/// Winning the guarded update is ownership, not authorization. The sweep
/// decides "every gate is satisfied" from a gate list it read before resolving
/// them, and a gate patch can land in between (adding an unmet gate, or
/// swapping a satisfied one for an unmet one). So each cause re-checks its
/// authority against the gates as stored NOW, in this transaction:
///
/// - `Satisfied` needs at least one gate and no unsatisfied one;
/// - `GatesRemoved` needs no gates at all;
/// - `Override` needs nothing: deciding not to wait is the point.
///
/// The guarded update writes the execution row, and a gate patch writes it
/// too, so a patch and a release that overlap conflict and one retries
/// against the other's committed result.
pub(crate) async fn release_conn(
    conn: &crate::storage::TrackedConnection,
    defaults: &dyn cairn_workflow::advancement::ProjectDefaultBranches,
    execution_id: &str,
    now: i64,
    cause: &ReleaseCause,
) -> DbResult<ConnRelease> {
    use cairn_workflow::gates::store;

    if !store::release_eligible_conn(conn, execution_id).await? {
        return Ok(ConnRelease::NotHeld);
    }
    let (authored, unsatisfied) = store::gate_counts_conn(conn, execution_id).await?;
    let existing = list_gates_conn(conn, execution_id).await?;
    let authorized = match cause {
        ReleaseCause::Satisfied => !existing.is_empty() && unsatisfied == 0,
        ReleaseCause::GatesRemoved => authored == 0,
        ReleaseCause::Override { .. } => true,
    };
    if !authorized {
        return Ok(ConnRelease::NotHeld);
    }
    let override_json = match cause {
        ReleaseCause::Override { principal } => {
            Some(serde_json::json!({ "principal": principal, "at": now }).to_string())
        }
        ReleaseCause::Satisfied | ReleaseCause::GatesRemoved => None,
    };
    if release_execution_conn(conn, execution_id, now, override_json.as_deref()).await? == 0 {
        return Ok(ConnRelease::NotHeld);
    }
    let mut rows = conn
        .query(
            "SELECT e.issue_id, e.lifecycle, e.seq, i.project_id
               FROM executions e LEFT JOIN issues i ON i.id = e.issue_id
              WHERE e.id = ?1",
            params![execution_id],
        )
        .await?;
    let (issue_id, lifecycle, seq, project_id) = match rows.next().await? {
        Some(row) => (
            row.opt_text(0)?,
            row.text(1)?,
            row.opt_i64(2)?,
            row.opt_text(3)?,
        ),
        None => return Ok(ConnRelease::NotHeld),
    };
    drop(rows);
    let project_id = project_id.as_deref();
    // Released, it has started: it is no longer gated and unreleased.
    let _ =
        cairn_db::stored_status::executions::set_ungated(conn, execution_id, project_id).await?;
    let mut supersessions = Vec::new();
    if let (Some(issue_id), "pending") = (issue_id.as_deref(), lifecycle.as_str()) {
        let actor = match cause {
            ReleaseCause::Override { principal, .. } => {
                crate::execution::canonical::SupersessionActor {
                    kind: "gate-override",
                    reference: Some(principal.to_string()),
                }
            }
            ReleaseCause::Satisfied | ReleaseCause::GatesRemoved => {
                crate::execution::canonical::SupersessionActor {
                    kind: "gate-release",
                    reference: Some(execution_id.to_string()),
                }
            }
        };
        // The fence is published BEFORE this row takes the slot, so there is
        // never an instant at which two rows read canonical.
        supersessions = crate::execution::canonical::supersede_canonical_conn(
            conn,
            issue_id,
            execution_id,
            &actor,
            now,
        )
        .await?;
        for supersession in &supersessions {
            let _ = cairn_db::stored_status::executions::set_superseded(
                conn,
                &supersession.superseded_execution_id,
                project_id,
                seq,
            )
            .await?;
        }
        conn.execute(
            "UPDATE executions SET lifecycle = 'canonical' WHERE id = ?1",
            params![execution_id],
        )
        .await?;
    }

    crate::execution::advancement::create_jobs_for_execution_conn(conn, defaults, execution_id)
        .await?;
    crate::transitions::outcome::recompute_execution_status_conn(conn, execution_id).await?;
    if let Some(issue_id) = issue_id.as_deref() {
        crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id).await?;
    }
    Ok(ConnRelease::Released(Released {
        issue_id,
        supersessions,
    }))
}

/// Latch a gate's foreclosure. Returns whether this call latched it; the guarded
/// latch admits exactly one caller.
async fn latch_foreclosure(
    db: &LocalDb,
    gate: &ExecutionGate,
    reason: &str,
    now: i64,
) -> Result<bool, String> {
    let gate_id = gate.id.clone();
    let reason = reason.to_string();
    db.write(|conn| {
        let gate_id = gate_id.clone();
        let reason = reason.clone();
        Box::pin(async move { latch_foreclosure_conn(conn, &gate_id, now, &reason).await })
    })
    .await
    .map_err(|error| format!("failed to latch gate foreclosure: {error}"))
}

/// The id of a gate's foreclosure message: a UUID derived from the gate, so the
/// message row itself records that the wake was delivered.
fn foreclosure_message_id(gate_id: &str) -> String {
    wake_message_id("gate-foreclosure", gate_id)
}

// ---------------------------------------------------------------------------
// Exactly-once wakes, shared by gate foreclosure and ask conditions
// ---------------------------------------------------------------------------

/// A wake's message id: a UUID derived from `{domain}:{id}`, so the message
/// row itself is the record that the wake was delivered. The push that
/// carries it is not: dismissing a pending notification deletes the push and
/// must not re-arm the wake.
pub(crate) fn wake_message_id(domain: &str, id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{domain}:{id}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// Whether the wake with this message id was already delivered. Check it in
/// the same transaction as [`send_wake_conn`].
pub(crate) async fn wake_already_sent_conn(
    conn: &crate::storage::TrackedConnection,
    message_id: &str,
) -> DbResult<bool> {
    Ok(crate::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM messages WHERE id = ?1",
        params![message_id],
    )
    .await?
    .is_some())
}

/// The run a wake to `recipient` addresses: its newest. `None` while the
/// recipient has never run, which leaves the wake owed.
pub(crate) async fn recipient_run_conn(
    conn: &crate::storage::TrackedConnection,
    recipient: &str,
) -> DbResult<Option<String>> {
    crate::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
        params![recipient],
    )
    .await
}

/// Insert the wake's message and its steering push.
pub(crate) async fn send_wake_conn(
    conn: &crate::storage::TrackedConnection,
    recipient: &str,
    recipient_run: &str,
    content: &str,
    push_key: &str,
    message_id: &str,
) -> DbResult<()> {
    cairn_attention::direct::insert_system_direct_push_with_message_id_conn(
        conn,
        recipient,
        recipient_run,
        content,
        DeliveryUrgency::Steer,
        Some(push_key),
        message_id,
    )
    .await
    .map(|_| ())
}

/// After the wake's transaction commits: nudge its recipient to take it.
pub(crate) fn nudge_woken(orch: &Orchestrator, recipient: &str, what: &str) {
    if let Err(error) =
        crate::messages::delivery::nudge_job_for_urgency(orch, recipient, DeliveryUrgency::Steer)
    {
        log::warn!("{what} wake for {recipient} is queued but the nudge failed: {error}");
    }
}

/// Wake whoever owns a foreclosed gate's judgment, unless that wake was
/// already delivered.
///
/// That is the thread that filed the execution (resolved as the held issue's
/// coordinator), except for a `tenet_verdict` gate: its judgment belongs to
/// the thread that PROPOSED the tenet, which is woken through its own session
/// rather than through the held issue's parent edge. A tenet whose row is gone
/// falls back to the filing thread, so the wake still lands somewhere.
///
/// The foreclosure message is the delivery record: its absence means the wake
/// is still owed, so a filer that could not be addressed when the gate
/// foreclosed is woken on the first sweep after it can be, and never twice,
/// even if the pending notification is dismissed. The check and the insert
/// share one transaction.
#[allow(clippy::too_many_arguments)]
async fn deliver_foreclosure(
    orch: &Orchestrator,
    db: &LocalDb,
    execution: &HeldExecution,
    gate: &ExecutionGate,
    gates: &[ExecutionGate],
    rendered: &str,
    reason: &str,
    latched_now: bool,
) -> Result<(), String> {
    let execution = execution.clone();
    let gate_id = gate.id.clone();
    let remaining: Vec<serde_json::Value> = gates
        .iter()
        .filter(|other| other.id != gate.id)
        .filter_map(|other| serde_json::from_str(&other.predicate_json).ok())
        .collect();
    let rendered = rendered.to_string();
    let reason = reason.to_string();
    let tenet_clause = serde_json::from_str::<TriggerClause>(&gate.predicate_json)
        .ok()
        .filter(|clause| {
            clause.get("fact").and_then(serde_json::Value::as_str)
                == Some(crate::tenets::TENET_GATE_FACT)
        });
    let delivered = db
        .write(|conn| {
            let execution = execution.clone();
            let gate_id = gate_id.clone();
            let remaining = remaining.clone();
            let rendered = rendered.clone();
            let reason = reason.clone();
            let tenet_clause = tenet_clause.clone();
            Box::pin(async move {
                let push_key = format!("gate:{gate_id}");
                let message_id = foreclosure_message_id(&gate_id);
                if wake_already_sent_conn(conn, &message_id).await? {
                    return Ok(None);
                }
                let Some(issue_id) = execution.issue_id.as_deref() else {
                    return Ok(None);
                };
                let recipient = match tenet_clause.as_ref() {
                    Some(clause) => tenet_proposer_session_conn(conn, clause).await?,
                    None => None,
                };
                let recipient = match recipient {
                    Some(TenetRecipient::Session(job)) => Some(job),
                    Some(TenetRecipient::Dormant) => None,
                    None => {
                        crate::orchestrator::wakes::coordinating_job_for_child(conn, issue_id)
                            .await?
                    }
                };
                let Some(recipient) = recipient else {
                    if latched_now {
                        log::warn!(
                            "gate {gate_id} foreclosed, but issue {issue_id} has no filing thread to wake yet; the wake stays owed"
                        );
                    }
                    return Ok(None);
                };
                let Some(recipient_run) = recipient_run_conn(conn, &recipient).await? else {
                    if latched_now {
                        log::warn!(
                            "gate {gate_id} foreclosed, but its recipient has no run to address yet; the wake stays owed"
                        );
                    }
                    return Ok(None);
                };
                let content = foreclosure_message(
                    conn,
                    &execution,
                    issue_id,
                    &rendered,
                    &reason,
                    &remaining,
                    tenet_clause.as_ref(),
                )
                .await?;
                send_wake_conn(
                    conn,
                    &recipient,
                    &recipient_run,
                    &content,
                    &push_key,
                    &message_id,
                )
                .await?;
                Ok(Some(recipient))
            })
        })
        .await
        .map_err(|error| format!("failed to deliver gate foreclosure: {error}"))?;

    if let Some(recipient) = delivered {
        nudge_woken(orch, &recipient, "gate foreclosure");
    }
    Ok(())
}

/// Who a tenet gate's foreclosure wakes.
enum TenetRecipient {
    /// The proposing thread's live session.
    Session(String),
    /// The proposing thread is closed: the wake stays owed until it reopens.
    Dormant,
}

/// The proposing thread of the tenet `clause` names, through its own session.
/// `None` when the tenet row is gone (its unanswered proposal was deleted with
/// its thread), so the caller falls back to the filing thread.
async fn tenet_proposer_session_conn(
    conn: &crate::storage::TrackedConnection,
    clause: &TriggerClause,
) -> DbResult<Option<TenetRecipient>> {
    let Some(Ok((project, number))) = clause
        .get("tenet")
        .and_then(serde_json::Value::as_str)
        .map(super::vocabulary::parse_tenet_uri)
    else {
        return Ok(None);
    };
    let crate::tenets::TenetLookup::Found(tenet) =
        crate::tenets::lookup_conn(conn, &project, number).await?
    else {
        return Ok(None);
    };
    // Establishing a session is refused for a closed thread; checking first
    // keeps that refusal from aborting the sweep's transaction.
    let active = crate::threads::thread_status_conn(conn, &tenet.proposing_thread_id)
        .await?
        .is_some_and(|status| status.is_active());
    if !active {
        return Ok(Some(TenetRecipient::Dormant));
    }
    crate::threads::ensure_thread_session_conn(conn, &tenet.proposing_thread_id, None)
        .await
        .map(|job| Some(TenetRecipient::Session(job)))
}

/// The message a foreclosure delivers: which execution, on which issue, which
/// predicate, what foreclosed it, and the exits as writes the reader can send
/// as-is.
///
/// A foreclosed tenet gate is the operator saying no (or the thread taking
/// its question back), so its exits are to ask again or to drop the work;
/// releasing the execution around the operator is not offered.
async fn foreclosure_message(
    conn: &crate::storage::TrackedConnection,
    execution: &HeldExecution,
    issue_id: &str,
    rendered: &str,
    reason: &str,
    remaining: &[serde_json::Value],
    tenet_clause: Option<&TriggerClause>,
) -> DbResult<String> {
    let issue_uri = crate::issues::relations::issue_uri_for_id(conn, issue_id).await?;
    let seq = execution
        .seq
        .map(|seq| seq.to_string())
        .unwrap_or_else(|| "?".to_string());
    let execution_uri = format!("{issue_uri}/executions/{seq}");
    if let Some(clause) = tenet_clause {
        let tenets_uri = match clause
            .get("tenet")
            .and_then(serde_json::Value::as_str)
            .map(super::vocabulary::parse_tenet_uri)
        {
            Some(Ok((project, _))) => cairn_uri::build_project_tenets_uri(&project),
            _ => "cairn://p/PROJECT/tenets".to_string(),
        };
        let mut regated = clause.clone();
        regated.insert(
            "tenet".into(),
            serde_json::Value::String(format!("{tenets_uri}/NEW")),
        );
        let mut gates = remaining.to_vec();
        gates.push(
            serde_json::to_value(&regated)
                .map_err(|error| DbError::internal(format!("unserializable gate: {error}")))?,
        );
        let gates = serde_json::to_string(&gates)
            .map_err(|error| DbError::internal(format!("unserializable gates: {error}")))?;
        return Ok(format!(
            "Held execution {seq} on {issue_uri} can no longer start on its own: its gate \
             `after {rendered}` is foreclosed \u{2014} {reason}.\n\n\
             It stays held (not released, not cancelled). The verdict is the operator's, so do \
             not release the work around it. Either:\n\
             - ask again: propose a new tenet with write({{changes:[{{target:\"{tenets_uri}\",mode:\"append\",payload:{{statement:\"...\"}}}}]}}), then hold this execution on it (NEW is the new tenet's number): write({{changes:[{{target:\"{execution_uri}\",mode:\"patch\",payload:{{after:{gates}}}}}]}})\n\
             - or drop the work: close {issue_uri}."
        ));
    }
    let remaining = serde_json::to_string(remaining)
        .map_err(|error| DbError::internal(format!("unserializable gates: {error}")))?;
    Ok(format!(
        "Held execution {seq} on {issue_uri} can no longer start on its own: its gate \
         `after {rendered}` is foreclosed \u{2014} {reason}.\n\n\
         It stays held (not released, not cancelled) until you decide. Either:\n\
         - patch the gate off: write({{changes:[{{target:\"{execution_uri}\",mode:\"patch\",payload:{{after:{remaining}}}}}]}})\n\
         - or release it early: write({{changes:[{{target:\"{execution_uri}\",mode:\"patch\",payload:{{release:true}}}}]}})"
    ))
}

/// The soonest instant after `now` at which an unsatisfied gate could become
/// true on its own, in unix seconds. Only `clock` gates answer.
///
/// The sweep loop folds this into its sleep bound so a `notBefore` releases on
/// time rather than up to a tick late. A due instant already in the past is
/// excluded: the pass that just ran handles it, and folding it in would let
/// one gate that keeps failing to resolve spin the loop.
pub async fn next_gate_due_after(orch: &Orchestrator, now: i64) -> Option<i64> {
    let vocabulary = gate_vocabulary();
    let mut soonest: Option<i64> = None;
    for db in orch.db.all_dbs().await {
        let predicates = db
            .read(|conn| {
                Box::pin(async move { list_waiting_gate_predicates_conn(conn, None).await })
            })
            .await
            .unwrap_or_else(|error| {
                log::error!("failed to read waiting gates for the sweep loop's bound: {error}");
                Vec::new()
            });
        for (_, predicate_json) in predicates {
            let Ok(clause) = serde_json::from_str::<TriggerClause>(&predicate_json) else {
                continue;
            };
            if let Some(due) = vocabulary.next_due_at(&clause).filter(|due| *due > now) {
                soonest = Some(soonest.map_or(due, |current| current.min(due)));
            }
        }
    }
    // A `clock` deferral on a pending approval, a headline's expiry, and an
    // owed recovery's deadline, and a wake owed to a parent thread are due on
    // the same bound.
    [
        soonest,
        super::ask_conditions::next_condition_due_after(orch, now).await,
        crate::threads::headlines::next_expiry_after(now),
        crate::notifications::next_recovery_due_after(orch, now).await,
        crate::notifications::parent_wakes::next_due_after(orch, now).await,
    ]
    .into_iter()
    .flatten()
    .min()
}

/// Fixtures this module's tests share with other modules' and crates' tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use crate::db::DbState;
    use crate::effects::types::WorkflowEffect;

    use crate::execution::recipe::LaunchIntent;
    use crate::mcp::handlers::executions::start_execution_from_collection;
    use crate::orchestrator::OrchestratorBuilder;

    use crate::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
    use crate::storage::{RowExt, SearchIndex};

    use serde_json::Value;

    /// The gate-sweep test world, shared with the execution queue's tests
    pub struct Env {
        pub _temp: tempfile::TempDir,
        pub orch: Orchestrator,
        pub db: Arc<LocalDb>,
        pub effects: mpsc::UnboundedReceiver<WorkflowEffect>,
    }

    /// A project `prj` with issues 1..=5 (all live), a parent issue 9 driven by
    /// a live coordinator node, and a real recipe on disk, so every filing below
    /// goes through the same launch path an agent's write does.
    pub async fn env(name: &str) -> Env {
        let temp = tempfile::tempdir().unwrap();
        let db = Arc::new(crate::storage::migrated_test_db(name).await);
        env_over(temp, db).await
    }

    /// `env` as after a restart: a new orchestrator over the same database
    /// and configuration, with nothing it held in memory.
    pub fn restarted(env: Env) -> Env {
        let Env { _temp, db, .. } = env;
        let (orch, effects) = orchestrator_over(_temp.path(), "search-restarted", db.clone());
        Env {
            _temp,
            orch,
            db,
            effects,
        }
    }

    pub async fn file(env: &Env, number: i32, after: Value) -> Result<String, String> {
        let clauses = super::super::authoring::parse_after(Some(&after), "after")?;
        let filing = crate::mcp::handlers::executions::resolve_filing(
            &env.orch,
            "prj",
            number,
            Some(RECIPE),
            Default::default(),
            None,
        )
        .await?;
        start_execution_from_collection(
            &env.orch,
            "prj",
            number,
            filing,
            None,
            None,
            None,
            LaunchIntent::NewAttempt,
            clauses,
        )
        .await
    }

    pub async fn resolve_issue(env: &Env, number: i32, status: &str) {
        env.db
            .execute(
                format!("UPDATE issues SET status = ?1, {status}_at = 5 WHERE number = ?2"),
                (status.to_string(), number),
            )
            .await
            .unwrap();
    }

    /// The newest execution on issue `number`: (id, status, released_at, jobs).
    pub async fn execution(env: &Env, number: i32) -> (String, String, Option<i64>, i64) {
        env.db
            .read(move |conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT e.id, e.status, e.released_at,
                                    (SELECT COUNT(*) FROM jobs j WHERE j.execution_id = e.id)
                               FROM executions e JOIN issues i ON i.id = e.issue_id
                              WHERE i.number = ?1 ORDER BY e.seq DESC LIMIT 1",
                            params![number],
                        )
                        .await?;
                    let row = rows.next().await?.unwrap();
                    Ok((row.text(0)?, row.text(1)?, row.opt_i64(2)?, row.i64(3)?))
                })
            })
            .await
            .unwrap()
    }

    pub async fn count(env: &Env, sql: &str) -> i64 {
        env.db.query_opt_i64(sql, ()).await.unwrap().unwrap()
    }

    pub fn advanced(env: &mut Env) -> Vec<String> {
        let mut advanced = Vec::new();
        while let Ok(effect) = env.effects.try_recv() {
            if let WorkflowEffect::AdvanceDag { execution_id, .. } = effect {
                advanced.push(execution_id);
            }
        }
        advanced
    }

    /// The instant the test world stands at: the services clock and every
    /// explicit sweep agree on it.
    pub const NOW: i64 = 1_900_000_000;

    pub fn now() -> i64 {
        NOW
    }

    pub const RECIPE: &str = "chore";

    /// [`env`] over a database the caller has already migrated.
    pub async fn env_over(temp: tempfile::TempDir, db: Arc<LocalDb>) -> Env {
        let config_dir = temp.path().join("config");
        let project_dir = temp.path().join("project");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        std::fs::create_dir_all(project_dir.join(".cairn/agents")).unwrap();
        for (path, body) in [
            (
                "recipes/chore.yaml",
                include_str!("../../../../../packs/core/recipes/chore.yaml"),
            ),
            (
                "recipes/build.yaml",
                include_str!("../../../../../packs/core/recipes/build.yaml"),
            ),
            (
                "agents/build.md",
                include_str!("../../../../../packs/core/agents/build.md"),
            ),
            (
                "agents/planner.md",
                include_str!("../../../../../packs/core/agents/planner.md"),
            ),
            (
                "agents/pr-review.md",
                include_str!("../../../../../packs/core/agents/pr-review.md"),
            ),
        ] {
            std::fs::write(config_dir.join(path), body).unwrap();
        }

        let mut seed = format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'Project', 'prj', '{}', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('ip', 'p', 9, 'Parent', 'active', 'active', 'none', 1, 1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('ep', 'recipe', 'ip', 'p', 'running', 1, 1);
             INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
               VALUES('coord', 'ep', 'p', 'ip', 'Coordinator', 'running', 'sess', 'coordinator', 1, 1);
             INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
               VALUES('run-coord', 'p', 'coord', 'ip', 'live', 1, 1);",
            project_dir.display()
        );
        for number in 1..=5 {
            seed.push_str(&format!(
                "INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_issue_id, parent_job_id, created_at, updated_at)
                   VALUES('i{number}', 'p', {number}, 'Issue {number}', 'active', 'active', 'none', 'ip', 'coord', 1, 1);"
            ));
        }
        db.execute_script(&seed).await.unwrap();
        let (orch, effects) = orchestrator_over(temp.path(), "search", db.clone());
        // The coordinator was claimed by this orchestrator's own boot.
        db.execute(
            "UPDATE jobs SET started_at = ?1 WHERE id = 'coord'",
            (orch.boot_at,),
        )
        .await
        .unwrap();
        Env {
            _temp: temp,
            orch,
            db,
            effects,
        }
    }

    pub fn orchestrator_over(
        root: &std::path::Path,
        search_dir: &str,
        db: Arc<LocalDb>,
    ) -> (Orchestrator, mpsc::UnboundedReceiver<WorkflowEffect>) {
        let config_dir = root.join("config");
        let search = Arc::new(SearchIndex::open_or_create(root.join(search_dir)).unwrap());
        // Creation-time evaluation reads the services clock, so it is pinned to
        // the same instant every explicit sweep below is taken at.
        let mut clock = crate::services::testing::MockClock::new();
        clock.expect_now().returning(|| NOW);
        clock.expect_now_u64().returning(|| NOW as u64);
        let services = Arc::new(
            TestServicesBuilder::new()
                .with_clock(clock)
                .with_process(RecordingProcessSpawner::new().clone())
                .build(),
        );
        let (tx, effects) = mpsc::unbounded_channel();
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(db.clone(), search)),
            services,
            config_dir,
            crate::resource_support::testing::port(),
        )
        .effect_tx(Some(tx))
        .build();
        (orch, effects)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    use super::*;

    use crate::execution::gates::vocabulary::{
        test_support::green_observation, CheckVerdictCoordinate, CheckVerdictFact, GateFact,
    };
    use crate::execution::recipe::LaunchIntent;
    use crate::mcp::handlers::executions::{patch_execution_gates, GatePatch};

    use crate::routes::FieldKind;

    use crate::execution::gates::vocabulary::BoxFuture;
    use crate::storage::RowExt;
    use serde_json::{json, Value};
    fn merged_after(number: i32) -> Value {
        json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": "merged"}])
    }
    /// A release whose node was claimed and never launched before the host
    /// stopped: the claim committed `running`, the run was never inserted. Boot
    /// reconciliation returns the job to pending and advances the execution
    /// durably, and the DAG then claims the same job again. The execution stays
    /// released throughout, so the queue does not count it twice.
    #[tokio::test]
    async fn a_claim_a_restart_cut_before_its_first_run_is_returned_to_pending_and_advanced() {
        let mut env = env("gate-sweep-restart-claim.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 1, "merged").await;
        let report = sweep_at(&env.orch, now()).await.unwrap();
        let (execution_id, _, released_at, _) = execution(&env, 2).await;
        assert_eq!(report.released, vec![execution_id.clone()]);
        assert_eq!(advanced(&mut env), vec![execution_id.clone()]);
        let pending_advances = format!(
            "SELECT COUNT(*) FROM effect_outbox
              WHERE kind = 'advance_dag' AND dedupe_key = '{execution_id}' AND state = 'pending'"
        );
        assert_eq!(
            count(&env, &pending_advances).await,
            1,
            "the release's advance is durable, so a restart before it runs replays it"
        );

        // The advance claims the node and hands it back to be started; the
        // host stops before it starts it, after the advance was acknowledged.
        let claimed =
            crate::execution::advancement::advance_execution_with_actions(&env.orch, &execution_id)
                .await
                .unwrap();
        assert_eq!(claimed.len(), 1, "{claimed:?}");
        let job_id = claimed[0].id.clone();
        env.db
            .execute("UPDATE effect_outbox SET state = 'done'", ())
            .await
            .unwrap();
        let job_status = format!("SELECT status FROM jobs WHERE id = '{job_id}'");
        let runs = format!("SELECT COUNT(*) FROM runs WHERE job_id = '{job_id}'");
        assert_eq!(
            env.db
                .query_opt_text(&job_status, ())
                .await
                .unwrap()
                .as_deref(),
            Some("running")
        );
        assert_eq!(count(&env, &runs).await, 0, "the claim has no run");

        let mut env = restarted(env);
        let boot_at = chrono::Utc::now().timestamp() + 1;
        let boot = env.orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::runs::queries::reconcile_stale_runs(
                &boot,
                boot.services.emitter.as_ref(),
                boot_at,
                &crate::agent_process::orphan::RecordingProcessTable::default(),
            )
        })
        .await
        .unwrap();

        assert_eq!(
            env.db
                .query_opt_text(&job_status, ())
                .await
                .unwrap()
                .as_deref(),
            Some("pending"),
            "boot returns the never-launched claim to pending"
        );
        assert!(
            advanced(&mut env).contains(&execution_id),
            "boot advances the execution"
        );
        assert_eq!(
            count(&env, &pending_advances).await,
            1,
            "through the outbox, so a second restart replays it"
        );
        let (_, status, still_released_at, _) = execution(&env, 2).await;
        assert_eq!(
            (status.as_str(), still_released_at),
            ("running", released_at),
            "the execution stays released: its slot was decided once"
        );

        let reclaimed =
            crate::execution::advancement::advance_execution_with_actions(&env.orch, &execution_id)
                .await
                .unwrap();
        assert_eq!(
            reclaimed
                .iter()
                .map(|job| job.id.as_str())
                .collect::<Vec<_>>(),
            vec![job_id.as_str()],
            "the DAG claims the same job again, to start it"
        );
    }
    #[tokio::test]
    async fn filing_an_unheld_attempt_refreshes_stale_completion_before_jobs_start() {
        let env = env("filing-unheld-progress.db").await;
        env.db
            .execute_script(
                "UPDATE issues SET status = 'complete', progress = 'complete', completed_at = 1
                   WHERE id = 'i2';
                 INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES('previous', 'recipe', 'i2', 'p', 'complete', 1, 1);",
            )
            .await
            .unwrap();

        let filed = crate::execution::recipe::start_recipe_execution_impl(
            &env.orch,
            "i2",
            Some(RECIPE),
            "p",
            None,
            None,
            None,
            None,
            None,
            None,
            crate::models::TriggerType::Manual,
            LaunchIntent::NewAttempt,
            false,
        )
        .await
        .unwrap();

        assert_eq!(filed.status.to_string(), "running");
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM jobs WHERE issue_id = 'i2'").await,
            0,
            "the filing refresh must precede job creation"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE id = 'i2'
                   AND status = 'active' AND progress = 'active'
                   AND closed_at IS NULL AND merged_at IS NULL AND done_at IS NULL"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE id = 'previous' AND lifecycle = 'superseded'"
            )
            .await,
            1
        );
    }
    #[tokio::test]
    async fn filing_a_held_attempt_projects_the_canonical_owner_or_backlog_without_one() {
        for (owner_status, expected) in [
            (None, "backlog"),
            (Some("held"), "backlog"),
            (Some("running"), "active"),
            (Some("complete"), "complete"),
        ] {
            let env = env("filing-held-progress.db").await;
            env.db
                .execute_script(
                    "UPDATE issues SET status = 'complete', progress = 'complete', completed_at = 1
                       WHERE id = 'i2';",
                )
                .await
                .unwrap();
            if let Some(status) = owner_status {
                env.db
                    .execute(
                        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                           VALUES('previous', 'recipe', 'i2', 'p', ?1, 1, 1)",
                        (status,),
                    )
                    .await
                    .unwrap();
            }

            file(&env, 2, merged_after(1)).await.unwrap();

            let (_, status, released_at, jobs) = execution(&env, 2).await;
            assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
            assert_eq!(
                count(
                    &env,
                    "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2' AND lifecycle = 'pending'"
                )
                .await,
                1
            );
            assert_eq!(
                count(
                    &env,
                    "SELECT COUNT(*) FROM executions WHERE id = 'previous' AND lifecycle = 'canonical'"
                )
                .await,
                i64::from(owner_status.is_some()),
                "a held successor must not supersede its owner"
            );
            assert_eq!(
                count(
                    &env,
                    &format!(
                        "SELECT COUNT(*) FROM issues WHERE id = 'i2'
                           AND status = '{expected}' AND progress = '{expected}'
                           AND closed_at IS NULL AND merged_at IS NULL AND done_at IS NULL"
                    )
                )
                .await,
                1,
                "canonical owner: {owner_status:?}"
            );
            assert_eq!(
                count(&env, "SELECT COUNT(*) FROM jobs WHERE issue_id = 'i2'").await,
                0
            );
        }
    }
    /// Plan verification 2: held on creation, released in place on merge.
    #[tokio::test]
    async fn a_held_execution_mints_nothing_until_its_gate_and_then_advances_in_place() {
        let mut env = env("gate-sweep-release.db").await;
        let reply = file(&env, 2, merged_after(1)).await.unwrap();

        let (held_id, status, released_at, jobs) = execution(&env, 2).await;
        assert!(reply.contains("\nOverlap check pending."), "{reply}");
        assert!(!reply.contains("Forecast"), "{reply}");
        overlap_reply_agrees(&env, &reply, &held_id).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM runtime_admission_requests").await,
            0
        );
        assert!(
            advanced(&mut env).is_empty(),
            "a held filing never advances"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE id = 'i2' AND status = 'backlog'"
            )
            .await,
            1,
            "an issue whose only execution is held has not started"
        );

        let report = sweep_at(&env.orch, now()).await.unwrap();
        assert!(report.released.is_empty(), "nothing happened yet");

        resolve_issue(&env, 1, "merged").await;
        let report = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(report.released, vec![held_id.clone()]);

        let (released_id, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(released_id, held_id, "the SAME row advanced");
        assert_eq!(status, "running");
        assert!(released_at.is_some());
        assert!(jobs > 0, "release minted the jobs");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2'"
            )
            .await,
            1,
            "release never creates a second execution"
        );
        assert_eq!(advanced(&mut env), vec![held_id.clone()]);
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE id IN (SELECT id FROM executions WHERE issue_id = 'i2') AND release_override_json IS NULL"
            )
            .await,
            1,
            "a satisfied release is not an override"
        );

        let report = sweep_at(&env.orch, now()).await.unwrap();
        assert!(report.released.is_empty());
        assert_eq!(execution(&env, 2).await.3, jobs, "no second set of jobs");
        assert!(advanced(&mut env).is_empty());
    }
    /// Plan verification 4: foreclosure holds and wakes the filing thread once.
    #[tokio::test]
    async fn foreclosure_holds_the_execution_and_wakes_its_filer_exactly_once() {
        let env = env("gate-sweep-foreclose.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 1, "closed").await;

        let first = sweep_at(&env.orch, now()).await.unwrap();
        let second = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(first.foreclosed.len(), 1);
        assert!(second.foreclosed.is_empty(), "the latch admits one sweep");
        assert!(first.released.is_empty() && second.released.is_empty());

        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(
            (status.as_str(), released_at, jobs),
            ("held", None, 0),
            "foreclosure holds: not released, not cancelled"
        );
        let messages = env
            .db
            .query_all(
                "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(messages.len(), 1, "exactly one message: {messages:?}");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM attention_pushes WHERE recipient = 'coord' AND key LIKE 'gate:%'"
            )
            .await,
            1
        );
    }
    fn resolved_after(number: i32, resolution: &str) -> Value {
        json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": resolution}])
    }

    /// A `done` gate on an issue that is already done when the gate is filed
    /// releases at filing.
    #[tokio::test]
    async fn a_done_gate_on_an_issue_already_done_releases_at_filing() {
        let env = env("gate-sweep-already-done.db").await;
        resolve_issue(&env, 1, "done").await;
        file(&env, 2, resolved_after(1, "done")).await.unwrap();
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert!(
            status == "running" && released_at.is_some() && jobs > 0,
            "released at filing: {status}, {released_at:?}, {jobs} jobs"
        );
    }

    /// An execution held on `done` whose issue went done with no nudge reaching
    /// any sweep (resolved while this host was down, or the hint lost) is
    /// released by the next host's first pass, with nobody releasing it by hand.
    #[tokio::test]
    async fn a_done_gate_whose_issue_went_done_unheard_releases_on_the_next_boot_pass() {
        let env = env("gate-sweep-done-unheard.db").await;
        file(&env, 2, resolved_after(1, "done")).await.unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE last_outcome = 'no_evidence'"
            )
            .await,
            1
        );
        resolve_issue(&env, 1, "done").await;

        let env = restarted(env);
        let report = sweep_at(&env.orch, now()).await.unwrap();
        let (execution_id, status, ..) = execution(&env, 2).await;
        assert_eq!(report.released, vec![execution_id]);
        assert_eq!(status, "running");
    }

    /// A resolution other than the one a gate asks for forecloses it, worded
    /// for what happened, and wakes its filer once: `done` can never become
    /// `merged`, and `merged` or `closed` can never become `done`.
    #[tokio::test]
    async fn a_resolution_other_than_the_one_asked_for_forecloses_and_wakes_once() {
        for (resolved, asked, says) in [
            ("done", "merged", "resolved done with no code landed"),
            ("merged", "done", "is merged; a resolution is terminal"),
            ("closed", "done", "is closed; a resolution is terminal"),
        ] {
            let case = format!("{resolved} against {asked}");
            let env = env(&format!("gate-sweep-foreclose-{resolved}-{asked}.db")).await;
            file(&env, 2, resolved_after(1, asked)).await.unwrap();
            resolve_issue(&env, 1, resolved).await;

            let first = sweep_at(&env.orch, now()).await.unwrap();
            let second = sweep_at(&env.orch, now()).await.unwrap();
            assert_eq!(first.foreclosed.len(), 1, "{case}");
            assert!(second.foreclosed.is_empty(), "{case}");
            let (_, status, released_at, _) = execution(&env, 2).await;
            assert_eq!((status.as_str(), released_at), ("held", None), "{case}");
            let messages = env
                .db
                .query_all(
                    "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(messages.len(), 1, "{case}: {messages:?}");
            assert!(messages[0].contains(says), "{case}: {}", messages[0]);
        }
    }

    /// Dismissing the pending foreclosure notification through the real dismiss
    /// path does not re-arm the wake: the message row is the delivery record.
    #[tokio::test]
    async fn dismissing_a_foreclosure_notification_does_not_resend_it() {
        use crate::messages::pending::{dismiss_pending_delivery, PendingDeliverySource};
        let env = env("gate-sweep-foreclose-dismiss.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 1, "closed").await;
        sweep_at(&env.orch, now()).await.unwrap();

        let pushes = "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE 'gate:%'";
        let messages = "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')";
        assert_eq!(
            (count(&env, pushes).await, count(&env, messages).await),
            (1, 1)
        );
        let push_id = env
            .db
            .query_opt_text(
                "SELECT id FROM attention_pushes WHERE key LIKE 'gate:%'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        dismiss_pending_delivery(&env.db, "coord", &push_id, PendingDeliverySource::Push)
            .await
            .unwrap();
        assert_eq!(
            count(&env, pushes).await,
            0,
            "dismissal deletes the pending push"
        );

        sweep_at(&env.orch, now()).await.unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(count(&env, pushes).await, 0, "no replacement push");
        assert_eq!(count(&env, messages).await, 1, "no duplicate message");
    }
    /// A self-gate whose evidence is already in is no wait at all: it files with
    /// no live producer and releases at once. The same gate with no evidence and
    /// no producer is still refused.
    #[tokio::test]
    async fn an_already_satisfied_self_gate_files_and_releases() {
        let env = env("gate-sweep-self-satisfied.db").await;
        let own_plan = |n: i32| json!([{"fact": "artifact_confirmed", "issue": format!("cairn://p/prj/{n}"), "artifact": "plan"}]);
        // A finished planner on 3 left a confirmed plan; the one on 4 left none.
        env.db
            .execute_script(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES('plan3', 'recipe', 'i3', 'p', 'complete', 1, 1),
                         ('plan4', 'recipe', 'i4', 'p', 'complete', 1, 1);
                 INSERT INTO jobs(id, execution_id, project_id, issue_id, status, created_at, updated_at)
                   VALUES('planner3', 'plan3', 'p', 'i3', 'complete', 1, 1),
                         ('planner4', 'plan4', 'p', 'i4', 'complete', 1, 1);
                 INSERT INTO artifacts(id, job_id, artifact_type, data, confirmed, created_at, updated_at)
                   VALUES('plan-a3', 'planner3', 'plan', '{}', 1, 1, 1);",
            )
            .await
            .unwrap();

        file(&env, 3, own_plan(3)).await.unwrap();
        let (_, _, released_at, jobs) = execution(&env, 3).await;
        assert!(
            released_at.is_some() && jobs > 0,
            "released at creation: {released_at:?}, {jobs} jobs"
        );

        file(&env, 4, own_plan(4)).await.unwrap_err();
    }
    fn canonical(after: Value) -> Vec<String> {
        super::super::authoring::canonical_predicates(
            &super::super::authoring::parse_after(Some(&after), "after").unwrap(),
            "after",
        )
        .unwrap()
    }
    /// The observation that waived a self-wait is latched with the gate on
    /// filing: the plan the preflight saw is gone by the time the filing
    /// commits, and nothing on the issue is live, yet the accepted gate keeps
    /// its satisfaction and releases instead of becoming a silent self-cycle.
    #[tokio::test]
    async fn the_satisfaction_that_waived_a_self_wait_is_latched_on_filing() {
        let env = env("gate-sweep-self-observed-filing.db").await;
        file(&env, 1, json!([])).await.unwrap();
        let snapshot = env
            .db
            .query_opt_text("SELECT snapshot FROM executions WHERE issue_id = 'i1'", ())
            .await
            .unwrap()
            .unwrap();
        let own_plan = canonical(
            json!([{"fact": "artifact_confirmed", "issue": "cairn://p/prj/3", "artifact": "plan"}]),
        );
        let observed = own_plan.iter().cloned().collect();

        crate::execution::recipe::file_held_with_observed_satisfaction(
            &env.orch,
            env.db.clone(),
            "i3",
            RECIPE,
            snapshot,
            own_plan,
            observed,
        )
        .await
        .unwrap();
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM execution_gates WHERE last_outcome = 'satisfied' AND satisfied_at IS NOT NULL").await,
            1,
            "the waiving observation is latched"
        );
        sweep_at(&env.orch, now()).await.unwrap();
        let (_, _, released_at, jobs) = execution(&env, 3).await;
        assert!(
            released_at.is_some() && jobs > 0,
            "released: {released_at:?}, {jobs} jobs"
        );
    }
    /// The same on patch: a newly added self-gate whose satisfaction was seen
    /// before the patch transaction keeps it, though the evidence is gone.
    #[tokio::test]
    async fn the_satisfaction_that_waived_a_self_wait_is_latched_on_patch() {
        let env = env("gate-sweep-self-observed-patch.db").await;
        file(&env, 5, merged_after(1)).await.unwrap();
        let (execution_id, ..) = execution(&env, 5).await;
        let own_plan = canonical(
            json!([{"fact": "artifact_confirmed", "issue": "cairn://p/prj/5", "artifact": "plan"}]),
        );
        let gates = canonical(json!([
            {"fact": "artifact_confirmed", "issue": "cairn://p/prj/5", "artifact": "plan"},
            {"fact": "issue_resolution", "issue": "cairn://p/prj/1", "resolution": "merged"}
        ]));

        super::super::authoring::replace_gates_observed(
            &env.orch,
            &execution_id,
            &gates,
            "execution 1 on cairn://p/prj/5",
            own_plan.iter().cloned().collect(),
        )
        .await
        .unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        let latched = format!(
            "SELECT COUNT(*) FROM execution_gates WHERE predicate_json = '{}' AND satisfied_at IS NOT NULL",
            own_plan[0]
        );
        assert_eq!(
            count(&env, &latched).await,
            1,
            "the waiving observation is latched"
        );
        let (_, status, released_at, _) = execution(&env, 5).await;
        assert_eq!(
            (status.as_str(), released_at),
            ("held", None),
            "still held on prj/1"
        );
    }
    /// A held execution whose own-artifact gate already latched may have its
    /// gates patched without a live producer: the latched gate waits on nothing.
    #[tokio::test]
    async fn patching_beside_a_latched_self_gate_needs_no_producer() {
        let env = env("gate-sweep-self-latched.db").await;
        let gates = |other: i32| {
            json!([
                {"fact": "artifact_confirmed", "issue": "cairn://p/prj/5", "artifact": "plan"},
                {"fact": "issue_resolution", "issue": format!("cairn://p/prj/{other}"), "resolution": "merged"}
            ])
        };
        file(&env, 5, json!([])).await.unwrap();
        file(&env, 5, gates(1)).await.unwrap();
        // The producer finishes with a confirmed plan, and a sweep latches it.
        env.db
            .execute_script(
                "UPDATE executions SET status = 'complete' WHERE issue_id = 'i5' AND seq = 1;
                 INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
                   VALUES('planner5', 'p', 'i5', 'complete', 1, 1);
                 INSERT INTO artifacts(id, job_id, artifact_type, data, confirmed, created_at, updated_at)
                   VALUES('plan-a5', 'planner5', 'plan', '{}', 1, 1, 1);",
            )
            .await
            .unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM execution_gates WHERE predicate_json LIKE '%artifact%' AND satisfied_at IS NOT NULL").await,
            1
        );

        let clauses = super::super::authoring::parse_after(Some(&gates(2)), "after").unwrap();
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: "/".to_string(),
            run_id: None,
            tool: "write".to_string(),
            payload: Value::Null,
            tool_use_id: None,
            thread_id: None,
            origin: None,
            callback_id: None,
        };
        patch_execution_gates(
            &env.orch,
            &request,
            "prj",
            5,
            2,
            GatePatch::Replace(clauses),
            false,
        )
        .await
        .unwrap();
    }
    /// Deleting a `pr_state` gate's target forecloses the dependent and wakes
    /// its filer, rather than leaving it held behind a PR that can never open.
    #[tokio::test]
    async fn deleting_a_pr_gate_target_forecloses_the_dependent() {
        let env = env("gate-sweep-deleted-pr-target.db").await;
        let after = json!([{"fact": "pr_state", "issue": "cairn://p/prj/1", "state": "merged"}]);
        file(&env, 2, after).await.unwrap();
        env.db
            .execute("DELETE FROM issues WHERE id = 'i1'", ())
            .await
            .unwrap();

        let first = sweep_at(&env.orch, now()).await.unwrap();
        let second = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(first.foreclosed.len(), 1);
        assert!(second.foreclosed.is_empty());
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')"
            )
            .await,
            1
        );
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
    }
    /// A filer that cannot be addressed when its gate forecloses (its job has
    /// no run yet, as a freshly established thread session does not) is still
    /// owed the wake: it arrives on the first sweep after a run exists, once.
    #[tokio::test]
    async fn a_foreclosure_wake_waits_for_an_addressable_filer_and_arrives_once() {
        let env = env("gate-sweep-foreclose-later.db").await;
        env.db
            .execute("DELETE FROM runs WHERE id = 'run-coord'", ())
            .await
            .unwrap();
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 1, "closed").await;

        let latched = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(
            latched.foreclosed.len(),
            1,
            "the latch does not wait for a recipient"
        );
        let owed = "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE 'gate:%'";
        assert_eq!(count(&env, owed).await, 0, "no run to address yet");
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(count(&env, owed).await, 0, "still owed, not dropped");

        env.db
            .execute(
                "INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
                   VALUES('run-later', 'p', 'coord', 'ip', 'live', 2, 2)",
                (),
            )
            .await
            .unwrap();
        let delivered = sweep_at(&env.orch, now()).await.unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert!(delivered.foreclosed.is_empty(), "the latch is not re-taken");
        assert_eq!(count(&env, owed).await, 1);
        let messages = env
            .db
            .query_all(
                "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-later')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(messages.len(), 1, "exactly one late wake: {messages:?}");
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
    }
    /// Plan verification 5: a chain runs one link at a time, and a burst is
    /// released in ascending issue order.
    #[tokio::test]
    async fn a_chain_walks_one_link_at_a_time() {
        let mut env = env("gate-sweep-chain.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        file(&env, 3, merged_after(2)).await.unwrap();
        file(&env, 4, merged_after(3)).await.unwrap();
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE status = 'held'"
            )
            .await,
            3,
            "every link is visible from the start"
        );

        for (merge, starts) in [(1, 2), (2, 3), (3, 4)] {
            resolve_issue(&env, merge, "merged").await;
            let report = sweep_at(&env.orch, now()).await.unwrap();
            assert_eq!(report.released, vec![execution(&env, starts).await.0]);
            assert_eq!(
                count(
                    &env,
                    "SELECT COUNT(*) FROM executions WHERE status = 'held'"
                )
                .await,
                (4 - starts) as i64,
                "only the next link starts"
            );
        }
        assert_eq!(advanced(&mut env).len(), 3);
    }
    #[tokio::test]
    async fn a_burst_is_released_in_ascending_issue_order_without_a_cap() {
        let mut env = env("gate-sweep-burst.db").await;
        for number in [5, 2, 4, 3] {
            file(&env, number, merged_after(1)).await.unwrap();
        }
        resolve_issue(&env, 1, "merged").await;
        let report = sweep_at(&env.orch, now()).await.unwrap();
        let mut expected = Vec::new();
        for number in [2, 3, 4, 5] {
            expected.push(execution(&env, number).await.0);
        }
        assert_eq!(report.released, expected, "all at once, in issue order");
        assert_eq!(advanced(&mut env), expected);
    }
    /// Plan verification 6, clock half.
    #[tokio::test]
    async fn a_clock_gate_in_the_past_releases_at_creation() {
        let mut env = env("gate-sweep-clock-past.db").await;
        let past = chrono::DateTime::from_timestamp(now() - 3600, 0).unwrap();
        let reply = file(
            &env,
            2,
            json!([{"fact": "clock", "notBefore": past.to_rfc3339()}]),
        )
        .await
        .unwrap();
        let (id, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(status, "running");
        assert!(released_at.is_some() && jobs > 0);
        assert_eq!(advanced(&mut env), vec![id.clone()]);
        // Released at creation, the reply still says where it went.
        filed_agrees(&env, &reply, &id).await;
        overlap_reply_agrees(&env, &reply, &id).await;
    }

    async fn overlap_reply_agrees(env: &Env, reply: &str, execution_id: &str) {
        let payload = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let payload = env.db.query_opt_text(
                    "SELECT payload FROM queue_placement_jobs WHERE id = ?1 AND json_extract(payload, '$.foreground_finished') = 1",
                    (format!("overlap:{execution_id}"),),
                ).await.unwrap();
                if let Some(payload) = payload {
                    break serde_json::from_str::<Value>(&payload).unwrap();
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }).await.expect("the actual filing reply must finish its marker without a restart");
        assert_eq!(
            payload["filing_outcome"]["pending"],
            json!(reply.contains("\nOverlap check pending."))
        );
        if payload["filing_outcome"]["pending"] == true {
            assert!(payload["filing_outcome"]["reason"].is_string());
        } else {
            assert!(payload["filing_outcome"]["reason"].is_null());
        }
        let reported: Vec<crate::execution::placement::overlap::OverlapNote> =
            serde_json::from_value(payload["reported_overlaps"].clone()).unwrap();
        for note in reported {
            assert!(reply.contains(&note.line()), "{reply}");
        }
    }

    async fn membership(env: &Env, execution_id: &str) -> String {
        env.db
            .query_opt_text(
                "SELECT membership_id FROM run_queue WHERE execution_id = ?1",
                (execution_id.to_string(),),
            )
            .await
            .unwrap()
            .expect("listed")
    }

    /// A filing reply names the place its placement record carries: the line
    /// is the persisted snapshot's, on the record the capture chose, and its
    /// queue number is the queue's own.
    async fn filed_agrees(env: &Env, reply: &str, execution_id: &str) {
        let (state, placement) = crate::execution::queue::filing_snapshot(&env.orch, execution_id)
            .await
            .unwrap();
        let placement = placement.expect("first membership records a placement");
        let persisted = env
            .db
            .query_opt_text(
                "SELECT json_extract(payload, '$.filing_snapshot') FROM queue_placements WHERE id = ?1",
                (placement.id.clone(),),
            )
            .await
            .unwrap()
            .expect("the reply's snapshot is persisted with its placement");
        let snapshot: crate::execution::placement::filing::FilingSnapshot =
            serde_json::from_str(&persisted).unwrap();
        assert!(
            reply.contains(&snapshot.line()),
            "reply: {reply}\nrecord: {}",
            snapshot.line()
        );
        assert_eq!(
            snapshot.queued,
            state.item(execution_id).and_then(|item| item.in_line())
        );
        assert_eq!(
            snapshot.ranking_pending,
            placement.status == "provisional" && snapshot.queued.is_some()
        );
    }
    /// A future `notBefore` bounds the sweep loop's sleep, and releases at the
    /// pass taken once it is due.
    #[tokio::test]
    async fn a_future_clock_gate_bounds_the_scheduler_sleep_and_releases_when_due() {
        let env = env("gate-sweep-clock-future.db").await;
        let due = now() + 3600;
        let at = chrono::DateTime::from_timestamp(due, 0).unwrap();
        file(
            &env,
            2,
            json!([{"fact": "clock", "notBefore": at.to_rfc3339()}]),
        )
        .await
        .unwrap();
        assert_eq!(execution(&env, 2).await.1, "held");

        assert_eq!(next_gate_due_after(&env.orch, now()).await, Some(due));
        assert_eq!(
            next_gate_due_after(&env.orch, due).await,
            None,
            "a due instant already reached is the sweep's, not the sleep bound's"
        );

        assert!(sweep_at(&env.orch, due - 1)
            .await
            .unwrap()
            .released
            .is_empty());
        let report = sweep_at(&env.orch, due).await.unwrap();
        assert_eq!(report.released, vec![execution(&env, 2).await.0]);
        assert_eq!(next_gate_due_after(&env.orch, now()).await, None);
    }
    /// `check_verdict` with its gated-ref coordinate pinned, so the sweep is
    /// exercised without a repository while the verdict itself is still judged
    /// by the real reuse guard.
    #[derive(Debug)]
    struct PinnedCheckVerdict(CheckVerdictCoordinate);
    impl GateFact for PinnedCheckVerdict {
        fn fact(&self) -> &'static str {
            CheckVerdictFact.fact()
        }
        fn fields(&self) -> &'static [(&'static str, FieldKind)] {
            CheckVerdictFact.fields()
        }
        fn example(&self) -> TriggerClause {
            CheckVerdictFact.example()
        }
        fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
            CheckVerdictFact.validate(clause)
        }
        fn resolve<'a>(
            &'a self,
            ctx: &'a GateContext<'a>,
            clause: &'a TriggerClause,
        ) -> BoxFuture<'a, DbResult<GateOutcome>> {
            Box::pin(async move {
                let issue = clause
                    .get("issue")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                super::super::vocabulary::check_verdict_evidence(
                    ctx.db_for_issue(issue).await,
                    &self.0,
                    clause.get("verdict"),
                )
                .map_err(DbError::internal)
            })
        }
        fn foreclosed<'a>(
            &'a self,
            _ctx: &'a GateContext<'a>,
            _clause: &'a TriggerClause,
        ) -> BoxFuture<'a, DbResult<Option<String>>> {
            Box::pin(async move { Ok(None) })
        }
        fn render(&self, clause: &TriggerClause) -> String {
            CheckVerdictFact.render(clause)
        }
    }
    /// Plan verification 6, check half: a reusable green from a lane that
    /// persists zero per-test rows (rust-fmt's shape) releases.
    #[tokio::test]
    async fn a_reusable_green_with_no_per_test_rows_releases_a_check_gate() {
        let env = env("gate-sweep-check.db").await;
        file(
            &env,
            2,
            json!([{"fact": "check_verdict", "check": "rust-fmt", "issue": "cairn://p/prj/1", "verdict": "passed"}]),
        )
        .await
        .unwrap();
        let mut vocabulary = gate_vocabulary();
        vocabulary.register(Arc::new(PinnedCheckVerdict(CheckVerdictCoordinate {
            project_id: "p".to_string(),
            check_name: "rust-fmt".to_string(),
            input_hash: "input-gated".to_string(),
            governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
                "commit-gated".to_string(),
            ),
            verdict_platforms: vec!["linux".to_string()],
            verdict_environment_hash: "env-gated".to_string(),
        })));

        assert!(sweep_with(&env.orch, &vocabulary, now())
            .await
            .unwrap()
            .released
            .is_empty());
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE last_outcome = 'no_evidence'"
            )
            .await,
            1,
            "no verdict yet is recorded as such, not as a refutation"
        );

        crate::execution::cache::record_fresh_check_observation(
            env.db.clone(),
            green_observation("obs-fmt", "p", "input-gated", "tree-gated", "env-gated"),
        )
        .unwrap();
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM check_test_results").await,
            0,
            "the lane persisted no per-test rows"
        );
        let report = sweep_with(&env.orch, &vocabulary, now()).await.unwrap();
        assert_eq!(report.released, vec![execution(&env, 2).await.0]);
    }
    /// Sweeps racing each other, and a manual release racing them, start the
    /// execution exactly once: one set of jobs, one advancement.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_sweeps_release_exactly_once() {
        let mut env = env("gate-sweep-concurrent.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        let (id, ..) = execution(&env, 2).await;
        resolve_issue(&env, 1, "merged").await;

        let mut handles = Vec::new();
        for _ in 0..4 {
            let orch = env.orch.clone();
            handles.push(cairn_common::task::spawn(async move {
                sweep(&orch).await.unwrap().released
            }));
        }
        let racing_release = {
            let orch = env.orch.clone();
            let id = id.clone();
            cairn_common::task::spawn(async move {
                release(&orch, &id, ReleaseCause::Satisfied).await.unwrap()
            })
        };
        let mut released = 0;
        for handle in handles {
            released += handle.await.unwrap().len();
        }
        released += usize::from(racing_release.await.unwrap().released());

        assert_eq!(released, 1, "exactly one caller owns the release");
        assert_eq!(
            count(
                &env,
                &format!(
                    "SELECT COUNT(*) - COUNT(DISTINCT recipe_node_id) FROM jobs WHERE execution_id = '{id}'"
                )
            )
            .await,
            0,
            "no node got a second job"
        );
        assert_eq!(advanced(&mut env), vec![id]);
    }
    async fn patch(env: &Env, number: i32, patch: GatePatch) -> Result<String, String> {
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: "/".to_string(),
            run_id: None,
            tool: "write".to_string(),
            payload: Value::Null,
            tool_use_id: None,
            thread_id: None,
            origin: None,
            callback_id: None,
        };
        patch_execution_gates(&env.orch, &request, "prj", number, 1, patch, false).await
    }
    use cairn_common::protocol::CallbackRequest;
    /// Plan verification 9: cycles are refused with their path.
    #[tokio::test]
    async fn a_wait_cycle_is_refused_naming_its_path() {
        let env = env("gate-sweep-cycle.db").await;
        file(&env, 2, merged_after(3)).await.unwrap();
        file(&env, 3, merged_after(2)).await.unwrap_err();
        file(&env, 4, merged_after(4)).await.unwrap_err();
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id IN ('i3', 'i4')"
            )
            .await,
            0,
            "a refused filing leaves nothing behind"
        );

        // Releasing the waiting link breaks the cycle, so the same filing is
        // then accepted.
        patch(&env, 2, GatePatch::Release).await.unwrap();
        file(&env, 3, merged_after(2)).await.unwrap();
    }
    /// An artifact or check-verdict gate is a wait edge like a resolution: a
    /// cycle through one is refused on filing and on gate patch alike.
    #[tokio::test]
    async fn a_cycle_through_artifact_and_check_gates_is_refused() {
        let env = env("gate-sweep-cycle-artifact.db").await;
        let plan_of = |n: i32| json!([{"fact": "artifact_confirmed", "issue": format!("cairn://p/prj/{n}"), "artifact": "plan"}]);
        let green_on = |n: i32| json!([{"fact": "check_verdict", "check": "lint", "issue": format!("cairn://p/prj/{n}"), "verdict": "passed"}]);

        file(&env, 2, plan_of(3)).await.unwrap();
        file(&env, 3, plan_of(2)).await.unwrap_err();
        file(&env, 3, green_on(2)).await.unwrap_err();

        // Through three issues and the patch door: 4 waits on 5's merge, 5 is
        // held on a clock, and re-gating 5 on 4's plan would close the loop.
        file(&env, 4, merged_after(5)).await.unwrap();
        file(
            &env,
            5,
            json!([{"fact": "clock", "notBefore": "2099-01-01T00:00:00Z"}]),
        )
        .await
        .unwrap();
        let clauses = super::super::authoring::parse_after(Some(&plan_of(4)), "after").unwrap();
        patch(&env, 5, GatePatch::Replace(clauses))
            .await
            .unwrap_err();
    }
    /// Waiting on your own issue's plan or verdict is legitimate while another
    /// live execution there can produce it, and refused, naming the way out,
    /// when none can. Waiting on your own resolution is always a cycle.
    #[tokio::test]
    async fn a_self_wait_on_an_artifact_or_verdict_needs_a_live_producer() {
        let env = env("gate-sweep-self-wait.db").await;
        let own_plan =
            json!([{"fact": "artifact_confirmed", "issue": "cairn://p/prj/3", "artifact": "plan"}]);
        let own_green = json!([{"fact": "check_verdict", "check": "lint", "issue": "cairn://p/prj/3", "verdict": "passed"}]);

        for after in [&own_plan, &own_green] {
            file(&env, 3, after.clone()).await.unwrap_err();
        }
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i3'"
            )
            .await,
            0,
            "a refused filing leaves nothing behind"
        );

        // A held producer produces nothing, so it does not count.
        file(&env, 3, merged_after(1)).await.unwrap();
        file(&env, 3, own_plan.clone()).await.unwrap_err();

        // A running one does.
        file(&env, 3, json!([])).await.unwrap();
        file(&env, 3, own_plan).await.unwrap();
        file(&env, 3, own_green).await.unwrap();
        file(&env, 3, merged_after(3)).await.unwrap_err();
    }
    #[tokio::test]
    async fn a_cancelled_canonical_attempt_cannot_produce_self_gate_evidence() {
        let env = env("gate-sweep-cancelled-producer.db").await;
        env.db.execute_script(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('cancelled', 'recipe', 'i3', 'p', 'cancelled', 1, 1);",
        ).await.unwrap();
        for after in [
            json!([{"fact": "artifact_confirmed", "issue": "cairn://p/prj/3", "artifact": "plan"}]),
            json!([{"fact": "check_verdict", "check": "lint", "issue": "cairn://p/prj/3", "verdict": "passed"}]),
        ] {
            file(&env, 3, after).await.unwrap_err();
        }
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i3'"
            )
            .await,
            1,
            "refused filings must leave no held successor",
        );
    }
    /// Plan verification 9: `{release:true}` records the principal, and gates on
    /// a released execution are frozen.
    #[tokio::test]
    async fn early_release_records_its_principal_and_freezes_the_gates() {
        let mut env = env("gate-sweep-override.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        let (id, ..) = execution(&env, 2).await;

        patch(&env, 2, GatePatch::Release).await.unwrap();
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(status, "running");
        assert!(released_at.is_some() && jobs > 0);
        assert_eq!(advanced(&mut env), vec![id.clone()]);

        let recorded: Value = serde_json::from_str(
            &env.db
                .query_opt_text(
                    "SELECT release_override_json FROM executions WHERE id = ?1",
                    (id.clone(),),
                )
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let expected_principal =
            serde_json::to_value(cairn_common::identity::PrincipalRef::Machine {
                device_id: env.orch.anon_device_manager.device_id(),
            })
            .unwrap();
        assert_eq!(recorded["principal"], expected_principal);
        assert_eq!(recorded["at"].as_i64(), released_at);

        patch(&env, 2, GatePatch::Replace(Vec::new()))
            .await
            .unwrap_err();
        patch(&env, 2, GatePatch::Release).await.unwrap_err();
    }
    #[tokio::test]
    async fn a_gate_patch_keeps_kept_evidence_and_emptying_it_starts_the_execution() {
        let mut env = env("gate-sweep-patch.db").await;
        let future = chrono::DateTime::from_timestamp(now() + 3600, 0).unwrap();
        let clock = json!({"fact": "clock", "notBefore": future.to_rfc3339()});
        file(&env, 2, json!([merged_after(1)[0].clone(), clock.clone()]))
            .await
            .unwrap();
        resolve_issue(&env, 1, "merged").await;
        sweep_at(&env.orch, now()).await.unwrap();
        let satisfied_before = count(
            &env,
            "SELECT COUNT(*) FROM execution_gates WHERE satisfied_at IS NOT NULL",
        )
        .await;
        assert_eq!(
            satisfied_before, 1,
            "the merge gate latched; the clock waits"
        );

        let clauses = super::super::authoring::parse_after(
            Some(&json!([clock, merged_after(1)[0].clone()])),
            "after",
        )
        .unwrap();
        let summary = patch(&env, 2, GatePatch::Replace(clauses)).await.unwrap();
        assert!(
            summary.contains("now waits after not before"),
            "got: {summary}"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE satisfied_at IS NOT NULL AND seq = 1"
            )
            .await,
            1,
            "a kept clause keeps its latch and takes its new position"
        );

        let summary = patch(&env, 2, GatePatch::Replace(Vec::new()))
            .await
            .unwrap();
        assert!(summary.contains("joined the run queue"), "got: {summary}");
        let (id, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(status, "running");
        assert!(released_at.is_some() && jobs > 0);
        assert_eq!(advanced(&mut env), vec![id]);
    }
    /// The held execution on issue `number` as the sweep enumerates it, and its
    /// gate list as of this moment — the snapshot a sweep resolves from.
    async fn snapshot(env: &Env, number: i32) -> (HeldExecution, Vec<ExecutionGate>) {
        let id = execution(env, number).await.0;
        let held = env
            .db
            .read(|conn| Box::pin(async move { list_held_executions_conn(conn).await }))
            .await
            .unwrap()
            .into_iter()
            .find(|held| held.execution_id == id)
            .unwrap();
        let gates = env
            .db
            .read(move |conn| {
                let id = id.clone();
                Box::pin(async move { list_gates_conn(conn, &id).await })
            })
            .await
            .unwrap();
        (held, gates)
    }
    async fn replace(env: &Env, number: i32, after: Value) -> Result<String, String> {
        let clauses = super::super::authoring::parse_after(Some(&after), "after").unwrap();
        patch(env, number, GatePatch::Replace(clauses)).await
    }
    /// Review finding: a sweep resolves the gate list it READ, and a patch can
    /// land between that read and the release. Each case below is that exact
    /// interleaving, made deterministic by handing the evaluation the stale
    /// snapshot: the sweep's view says "all satisfied", the stored gates do
    /// not, and the stored gates win.
    #[tokio::test]
    async fn a_gate_added_while_a_sweep_runs_is_not_bypassed() {
        let mut env = env("gate-sweep-race-add.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        let (held, stale) = snapshot(&env, 2).await;

        // The patch lands after the sweep read [A]: now [A, B] with B unmet.
        replace(
            &env,
            2,
            json!([merged_after(1)[0].clone(), merged_after(3)[0].clone()]),
        )
        .await
        .unwrap();
        resolve_issue(&env, 1, "merged").await;

        let evaluation =
            evaluate_gates(&env.orch, &env.db, &gate_vocabulary(), &held, &stale, now())
                .await
                .unwrap();
        assert!(
            !evaluation.released,
            "the stale view must not authorize a release"
        );
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
        assert!(advanced(&mut env).is_empty());

        // An authoritative sweep sees B and keeps holding; B landing releases.
        assert!(sweep_at(&env.orch, now())
            .await
            .unwrap()
            .released
            .is_empty());
        resolve_issue(&env, 3, "merged").await;
        assert_eq!(sweep_at(&env.orch, now()).await.unwrap().released.len(), 1);
    }
    #[tokio::test]
    async fn a_gate_swapped_out_while_a_sweep_runs_is_not_bypassed() {
        let env = env("gate-sweep-race-swap.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        let (held, stale) = snapshot(&env, 2).await;

        // The patch replaces A with an unmet B after the sweep read [A].
        replace(&env, 2, merged_after(3)).await.unwrap();
        resolve_issue(&env, 1, "merged").await;

        let evaluation =
            evaluate_gates(&env.orch, &env.db, &gate_vocabulary(), &held, &stale, now())
                .await
                .unwrap();
        assert!(!evaluation.released);
        assert_eq!(execution(&env, 2).await.3, 0, "no jobs were minted");
    }
    /// A gate naming a project this host cannot see is silence, not a
    /// foreclosure: the project may be a replica not yet open.
    #[tokio::test]
    async fn a_gate_on_an_unreachable_project_waits_instead_of_foreclosing() {
        let env = env("gate-sweep-unreachable.db").await;
        file(
            &env,
            2,
            json!([{"fact": "issue_resolution", "issue": "cairn://p/ghost/1", "resolution": "merged"}]),
        )
        .await
        .unwrap();
        let report = sweep_at(&env.orch, now()).await.unwrap();
        assert!(report.foreclosed.is_empty() && report.released.is_empty());
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')"
            )
            .await,
            0
        );
    }
    /// Review finding: resolving the issue that OWNS a held execution means it
    /// never starts, even once its gates come true, and it cannot be released
    /// by hand either.
    #[tokio::test]
    async fn a_held_execution_on_a_resolved_issue_never_starts() {
        let mut env = env("gate-sweep-owner-closed.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 2, "closed").await;
        resolve_issue(&env, 1, "merged").await;

        assert!(sweep_at(&env.orch, now())
            .await
            .unwrap()
            .released
            .is_empty());
        let (id, _, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((released_at, jobs), (None, 0));
        assert_eq!(
            release(&env.orch, &id, ReleaseCause::Satisfied)
                .await
                .unwrap(),
            ReleaseOutcome::NotHeld
        );
        patch(&env, 2, GatePatch::Release).await.unwrap_err();
        assert!(advanced(&mut env).is_empty());
    }
    async fn lifecycle(env: &Env, id: &str) -> String {
        env.db
            .query_opt_text(
                "SELECT lifecycle FROM executions WHERE id = ?1",
                (id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap()
    }
    async fn seed_live_attempt(env: &Env) {
        env.db
            .execute_script(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES('live', 'recipe', 'i5', 'p', 'running', 1, 1);
                 INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status, uri_segment, created_at, updated_at)
                   VALUES('live-job', 'live', 'p', 'i5', 'Builder', 'running', 'builder', 1, 1);",
            )
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn a_held_next_attempt_fences_nothing_until_it_starts() {
        let env = env("gate-sweep-pending.db").await;
        seed_live_attempt(&env).await;

        let summary = file(&env, 5, merged_after(1)).await.unwrap();
        assert!(
            summary.contains("Filing it fenced nothing: execution 1 keeps running"),
            "got: {summary}"
        );
        let (held, ..) = execution(&env, 5).await;
        assert_eq!(lifecycle(&env, &held).await, "pending");
        assert_eq!(
            lifecycle(&env, "live").await,
            "canonical",
            "the live attempt still owns it"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM jobs WHERE id = 'live-job' AND status = 'running'"
            )
            .await,
            1,
            "its job was not cancelled"
        );
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM execution_supersessions").await,
            0
        );

        resolve_issue(&env, 1, "merged").await;
        assert_eq!(
            sweep_at(&env.orch, now()).await.unwrap().released,
            vec![held.clone()]
        );
        assert_eq!(lifecycle(&env, &held).await, "canonical");
        assert_eq!(lifecycle(&env, "live").await, "superseded");
        assert_eq!(
            count(
                &env,
                &format!(
                    "SELECT COUNT(*) FROM execution_supersessions
                      WHERE superseded_execution_id = 'live' AND successor_execution_id = '{held}'
                        AND actor_kind = 'gate-release'"
                )
            )
            .await,
            1,
            "release performed the supersede a launch would have"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i5' AND lifecycle = 'canonical'"
            )
            .await,
            1
        );
    }
    /// If the attempt a held filing was waiting to follow finishes first, the
    /// release supersedes a finished execution and cancels nothing.
    #[tokio::test]
    async fn a_release_after_the_prior_attempt_finished_cancels_nothing() {
        let env = env("gate-sweep-pending-finished.db").await;
        seed_live_attempt(&env).await;
        file(&env, 5, merged_after(1)).await.unwrap();
        env.db
            .execute_script(
                "INSERT INTO runs(id, job_id, project_id, issue_id, status, created_at, updated_at)
                   VALUES('finished-run', 'live-job', 'p', 'i5', 'exited', 1, 3);
                 UPDATE jobs SET status = 'complete' WHERE id = 'live-job';
                 UPDATE executions SET status = 'complete', completed_at = 3 WHERE id = 'live';",
            )
            .await
            .unwrap();

        resolve_issue(&env, 1, "merged").await;
        assert_eq!(sweep_at(&env.orch, now()).await.unwrap().released.len(), 1);
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM jobs WHERE id = 'live-job' AND status = 'complete'"
            )
            .await,
            1,
            "a finished job is left exactly as it finished"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE id = 'live' AND status = 'complete'"
            )
            .await,
            1
        );
    }
    /// A queued execution none of whose nodes has launched can be held after
    /// all: it leaves the run queue keeping its number, its unclaimed jobs go,
    /// and the override names who decided. Once a node launches, the patch is
    /// refused with what to do instead.
    #[tokio::test]
    async fn a_queued_execution_can_be_held_until_a_node_launches() {
        let env = env("gate-sweep-rehold.db").await;
        env.orch
            .update_settings(crate::models::UpdateSettings {
                max_concurrent_executions: Some(1),
                ..Default::default()
            })
            .unwrap();
        file(&env, 1, json!([])).await.unwrap();
        let reply = file(&env, 2, json!([])).await.unwrap();
        let (id, _, _, jobs) = execution(&env, 2).await;
        assert!(jobs > 0);
        let queue = crate::execution::queue::read(&env.orch).await.unwrap();
        assert!(queue.item(&id).is_some() && !queue.runs(&id), "{queue:?}");
        filed_agrees(&env, &reply, &id).await;
        let first = membership(&env, &id).await;
        let insertion = |state: &str, membership: &str| {
            format!(
                "SELECT COUNT(*) FROM queue_placement_jobs WHERE kind = 'insertion'
                  AND execution_id = '{id}' AND membership_id = '{membership}'{state}"
            )
        };
        assert_eq!(count(&env, &insertion("", &first)).await, 1);

        async fn as_operator(env: &Env, after: Value) -> Result<String, String> {
            let operator = CallbackRequest {
                origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
                ..Default::default()
            };
            let clauses = super::super::authoring::parse_after(Some(&after), "after").unwrap();
            patch_execution_gates(
                &env.orch,
                &operator,
                "prj",
                2,
                1,
                GatePatch::Replace(clauses),
                false,
            )
            .await
        }
        // No authority without an authenticated caller, and nothing to remove.
        replace(&env, 2, merged_after(1)).await.unwrap_err();
        let empty = as_operator(&env, json!([])).await.unwrap_err();
        assert!(empty.contains("no gates to remove"), "got: {empty}");

        let summary = as_operator(&env, merged_after(1)).await.unwrap();
        assert!(summary.contains("left the run queue"), "got: {summary}");
        let (same, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(
            (same.as_str(), status.as_str(), released_at, jobs),
            (id.as_str(), "held", None, 0)
        );
        let queue = crate::execution::queue::read(&env.orch).await.unwrap();
        assert!(queue.item(&id).is_none(), "{queue:?}");
        assert_eq!(
            count(&env, &insertion(" AND state = 'cancelled'", &first)).await,
            1,
            "leaving the list ends that membership's obligation"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions
                  WHERE reason = 'reheld' AND actor_kind = 'operator'"
            )
            .await,
            1
        );

        // Its gate releases it; once a node has launched it cannot be held.
        resolve_issue(&env, 1, "merged").await;
        sweep_at(&env.orch, now()).await.unwrap();
        let (_, _, released_at, jobs) = execution(&env, 2).await;
        assert!(released_at.is_some() && jobs > 0);
        // The gate release is a first membership again: a new incarnation
        // with its own obligation and provisional placement.
        let second = membership(&env, &id).await;
        assert_ne!(second, first);
        assert_eq!(count(&env, &insertion("", &second)).await, 1);
        assert_eq!(
            count(
                &env,
                &format!(
                    "SELECT COUNT(*) FROM queue_placements
                      WHERE execution_id = '{id}' AND membership_id = '{second}' AND status = 'provisional'"
                ),
            )
            .await,
            1
        );
        env.db
            .execute(
                "UPDATE jobs SET status = 'running' WHERE execution_id = ?1",
                (id.clone(),),
            )
            .await
            .unwrap();
        let started = as_operator(&env, merged_after(3)).await.unwrap_err();
        assert!(started.contains("has already started"), "got: {started}");
    }
}
